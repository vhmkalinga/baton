package baton

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vhmkalinga/baton/internal/testdb"
)

func TestMain(m *testing.M) { os.Exit(testdb.Main(m, Migrate)) }

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// fast is a worker config for tests: short leases, quick retries, no election.
func fast(name string) WorkerConfig {
	return WorkerConfig{
		ID: name, Name: name, Concurrency: 4,
		LeaseTTL: 3 * time.Second, Heartbeat: 500 * time.Millisecond, PollInterval: 50 * time.Millisecond,
		Backoff: Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond},
		Logger:  quiet,
	}
}

// runWorker starts a worker and stops it when the test ends.
func runWorker(t *testing.T, pool *pgxpool.Pool, handlers map[string]Handler, cfg WorkerConfig) *Worker {
	t.Helper()
	w, err := NewWorker(pool, handlers, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := w.Run(ctx); err != nil {
			t.Errorf("worker %s: %v", cfg.ID, err)
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return w
}

func mustEnqueue(t *testing.T, c *Client, p EnqueueParams) *Job {
	t.Helper()
	job, _, err := c.Enqueue(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

// waitFor polls until cond holds or the deadline passes.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitForState(t *testing.T, c *Client, id int64, want State) *Job {
	t.Helper()
	var job *Job
	waitFor(t, 15*time.Second, fmt.Sprintf("job %d to be %s", id, want), func() bool {
		var err error
		job, err = c.Job(context.Background(), id)
		return err == nil && job.State == want
	})
	return job
}

func eventKinds(t *testing.T, c *Client, id int64) []string {
	t.Helper()
	events, err := c.JobEvents(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	kinds := make([]string, len(events))
	for i, e := range events {
		kinds[i] = e.Kind
	}
	return kinds
}

func TestJobRunsAndRecordsItsHistory(t *testing.T) {
	pool := testdb.New(t)
	c := NewClient(pool)
	runWorker(t, pool, map[string]Handler{
		"greet": func(ctx context.Context, job *Job) error { return job.SetResult(map[string]string{"hello": "world"}) },
	}, fast("w1"))

	job := mustEnqueue(t, c, EnqueueParams{Kind: "greet", Args: map[string]int{"n": 1}})
	if job.State != StateAvailable || job.Attempt != 0 {
		t.Fatalf("new job = %s attempt %d", job.State, job.Attempt)
	}
	done := waitForState(t, c, job.ID, StateSucceeded)
	if done.Attempt != 1 || done.Fence != nil || done.WorkerID == nil || *done.WorkerID != "w1" {
		t.Fatalf("finished job: attempt=%d fence=%v worker=%v", done.Attempt, done.Fence, done.WorkerID)
	}
	if string(done.Result) != `{"hello": "world"}` {
		t.Fatalf("result = %s", done.Result)
	}
	if got, want := eventKinds(t, c, job.ID), []string{"enqueued", "claimed", "succeeded"}; !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestConcurrentWorkersNeverShareAJob(t *testing.T) {
	pool := testdb.New(t)
	c := NewClient(pool)
	const jobs = 400
	var runs sync.Map
	var total atomic.Int64
	handler := func(ctx context.Context, job *Job) error {
		n, _ := runs.LoadOrStore(job.ID, new(atomic.Int64))
		n.(*atomic.Int64).Add(1)
		total.Add(1)
		return nil
	}
	for i := range jobs {
		mustEnqueue(t, c, EnqueueParams{Kind: "count", Args: map[string]int{"i": i}})
	}
	for i := range 6 {
		cfg := fast(fmt.Sprintf("w%d", i))
		cfg.Concurrency = 8
		runWorker(t, pool, map[string]Handler{"count": handler}, cfg)
	}
	waitFor(t, 30*time.Second, "all jobs to succeed", func() bool {
		s, err := c.Stats(context.Background())
		return err == nil && s.Succeeded == jobs
	})
	if total.Load() != jobs {
		t.Fatalf("handlers ran %d times for %d jobs", total.Load(), jobs)
	}
	runs.Range(func(id, n any) bool {
		if n.(*atomic.Int64).Load() != 1 {
			t.Errorf("job %d ran %d times", id, n.(*atomic.Int64).Load())
		}
		return true
	})
}

func TestFencingRejectsACompletionFromAReplacedWorker(t *testing.T) {
	pool := testdb.New(t)
	c := NewClient(pool)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE TABLE ledger (job_id bigint, fence bigint)`); err != nil {
		t.Fatal(err)
	}

	gates := map[string]chan struct{}{"slow": make(chan struct{}), "fresh": make(chan struct{})}
	completions := make(chan error, 2)
	handler := func(ctx context.Context, job *Job) error {
		<-gates[*job.WorkerID]
		err := job.Complete(ctx, func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO ledger VALUES ($1, $2)`, job.ID, *job.Fence)
			return err
		})
		completions <- err
		return err
	}

	// The slow worker never renews in time: its heartbeat is longer than the test.
	slowCfg := fast("slow")
	slowCfg.LeaseTTL, slowCfg.Heartbeat, slowCfg.Concurrency = time.Minute, 30*time.Second, 1
	runWorker(t, pool, map[string]Handler{"pay": handler}, slowCfg)
	job := mustEnqueue(t, c, EnqueueParams{Kind: "pay"})
	running := waitForState(t, c, job.ID, StateRunning)
	staleFence := *running.Fence

	// Its lease runs out and the leader hands the job to another worker.
	if _, err := pool.Exec(ctx, `UPDATE baton_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, job.ID); err != nil {
		t.Fatal(err)
	}
	leader := NewCoordinator(pool, "leader", CoordinatorConfig{Backoff: Backoff{Base: time.Millisecond, Max: time.Millisecond}}, quiet)
	leader.tick(ctx)
	if ok, _ := leader.IsLeader(); !ok {
		t.Fatal("coordinator did not become leader")
	}
	waitForState(t, c, job.ID, StateRetryable)
	runWorker(t, pool, map[string]Handler{"pay": handler}, fast("fresh"))
	waitForState(t, c, job.ID, StateRunning)
	close(gates["fresh"])
	if err := <-completions; err != nil {
		t.Fatalf("fresh worker could not complete: %v", err)
	}
	done := waitForState(t, c, job.ID, StateSucceeded)

	// The original worker wakes up and tries to finish the job it lost.
	close(gates["slow"])
	if err := <-completions; !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale completion returned %v, want ErrLeaseLost", err)
	}

	var rows, fence int64
	if err := pool.QueryRow(ctx, `SELECT count(*), max(fence) FROM ledger`).Scan(&rows, &fence); err != nil {
		t.Fatal(err)
	}
	if rows != 1 || fence == staleFence || done.Attempt != 2 {
		t.Fatalf("ledger rows=%d fence=%d (stale %d), attempts=%d", rows, fence, staleFence, done.Attempt)
	}
	want := []string{"enqueued", "claimed", "lease_expired", "claimed", "succeeded", "fence_rejected"}
	waitFor(t, 5*time.Second, "the rejection to be recorded", func() bool { return slices.Equal(eventKinds(t, c, job.ID), want) })
}

func TestFailuresBackOffThenDeadLetterAndCanBeRetried(t *testing.T) {
	pool := testdb.New(t)
	c := NewClient(pool)
	var healthy atomic.Bool
	runWorker(t, pool, map[string]Handler{
		"flaky": func(ctx context.Context, job *Job) error {
			if healthy.Load() {
				return nil
			}
			return errors.New("upstream returned 503")
		},
	}, fast("w1"))

	job := mustEnqueue(t, c, EnqueueParams{Kind: "flaky", MaxAttempts: 3})
	dead := waitForState(t, c, job.ID, StateDead)
	if dead.Attempt != 3 || dead.LastError == nil || *dead.LastError != "upstream returned 503" || dead.FinishedAt == nil {
		t.Fatalf("dead job: attempt=%d error=%v", dead.Attempt, dead.LastError)
	}
	want := []string{"enqueued", "claimed", "failed", "claimed", "failed", "claimed", "dead_lettered"}
	if got := eventKinds(t, c, job.ID); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}

	healthy.Store(true)
	retried, err := c.Retry(context.Background(), job.ID)
	if err != nil || retried.State != StateAvailable || retried.Attempt != 0 {
		t.Fatalf("retry = %+v, %v", retried, err)
	}
	if done := waitForState(t, c, job.ID, StateSucceeded); done.Attempt != 1 {
		t.Fatalf("attempt after retry = %d", done.Attempt)
	}
	if _, err := c.Retry(context.Background(), job.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("retrying a succeeded job: %v", err)
	}
}

func TestPermanentErrorsPanicsAndTimeouts(t *testing.T) {
	pool := testdb.New(t)
	c := NewClient(pool)
	runWorker(t, pool, map[string]Handler{
		"invalid": func(ctx context.Context, job *Job) error { return Permanent(errors.New("no such account")) },
		"panics":  func(ctx context.Context, job *Job) error { panic("boom") },
		"hangs":   func(ctx context.Context, job *Job) error { <-ctx.Done(); return ctx.Err() },
	}, fast("w1"))

	invalid := mustEnqueue(t, c, EnqueueParams{Kind: "invalid"})
	if j := waitForState(t, c, invalid.ID, StateDead); j.Attempt != 1 {
		t.Fatalf("permanent error used %d attempts", j.Attempt)
	}

	panics := mustEnqueue(t, c, EnqueueParams{Kind: "panics", MaxAttempts: 1})
	if j := waitForState(t, c, panics.ID, StateDead); j.LastError == nil || !strings.Contains(*j.LastError, "panic: boom") {
		t.Fatalf("panic error = %v", j.LastError)
	}

	hangs := mustEnqueue(t, c, EnqueueParams{Kind: "hangs", MaxAttempts: 1, Timeout: time.Second})
	if j := waitForState(t, c, hangs.ID, StateDead); j.LastError == nil || !strings.Contains(*j.LastError, "timed out after 1s") {
		t.Fatalf("timeout error = %v", j.LastError)
	}

	unknown := mustEnqueue(t, c, EnqueueParams{Kind: "unknown", MaxAttempts: 1})
	if j := waitForState(t, c, unknown.ID, StateDead); j.LastError == nil || !strings.Contains(*j.LastError, `no handler for kind "unknown"`) {
		t.Fatalf("unknown kind error = %v", j.LastError)
	}
}

func TestGracefulShutdownReturnsUnfinishedJobs(t *testing.T) {
	pool := testdb.New(t)
	c := NewClient(pool)
	cfg := fast("w1")
	cfg.ShutdownTimeout = 200 * time.Millisecond
	w, err := NewWorker(pool, map[string]Handler{
		"long": func(ctx context.Context, job *Job) error { <-ctx.Done(); return ctx.Err() },
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() { done <- w.Run(ctx) }()

	job := mustEnqueue(t, c, EnqueueParams{Kind: "long"})
	waitForState(t, c, job.ID, StateRunning)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	j, err := c.Job(context.Background(), job.ID)
	if err != nil || j.State != StateAvailable || j.Attempt != 0 {
		t.Fatalf("after shutdown: %+v, %v", j, err)
	}
	if got := eventKinds(t, c, job.ID); got[len(got)-1] != "released" {
		t.Fatalf("events = %v", got)
	}
	var state string
	if err := pool.QueryRow(context.Background(), `SELECT state FROM baton_nodes WHERE id = 'w1'`).Scan(&state); err != nil || state != "stopped" {
		t.Fatalf("node state = %q, %v", state, err)
	}
}

func TestLeaderElectionFailsOverAndFencesTheOldTerm(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	cfg := CoordinatorConfig{LeaderTTL: time.Second, Interval: time.Hour}
	a := NewCoordinator(pool, "a", cfg, quiet)
	b := NewCoordinator(pool, "b", cfg, quiet)

	a.tick(ctx)
	b.tick(ctx)
	if ok, term := a.IsLeader(); !ok || term != 1 {
		t.Fatalf("a: leader=%v term=%d", ok, term)
	}
	if ok, _ := b.IsLeader(); ok {
		t.Fatal("two leaders")
	}

	// a stops renewing (it is paused or dead); b takes over with a new term.
	time.Sleep(1200 * time.Millisecond)
	b.tick(ctx)
	if ok, term := b.IsLeader(); !ok || term != 2 {
		t.Fatalf("b: leader=%v term=%d", ok, term)
	}
	// a wakes up still believing it leads term 1: its duties are fenced out.
	if err := a.fenced(ctx, 1, func(pgx.Tx) error { return nil }); !errors.Is(err, errNotLeader) {
		t.Fatalf("stale leader duty: %v", err)
	}
	a.tick(ctx)
	if ok, _ := a.IsLeader(); ok {
		t.Fatal("a still thinks it leads")
	}

	// A clean shutdown hands over at once.
	b.resign()
	a.tick(ctx)
	if ok, term := a.IsLeader(); !ok || term != 3 {
		t.Fatalf("after resign a: leader=%v term=%d", ok, term)
	}
	var elections int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM baton_events WHERE kind = 'leader_elected'`).Scan(&elections); err != nil || elections != 3 {
		t.Fatalf("elections = %d, %v", elections, err)
	}
}

func TestSchedulesFireOncePerTickEvenWithTwoLeaders(t *testing.T) {
	pool := testdb.New(t)
	c := NewClient(pool)
	ctx := context.Background()
	s, err := c.UpsertSchedule(ctx, ScheduleParams{Name: "report", Spec: "@every 1m", Kind: "report"})
	if err != nil {
		t.Fatal(err)
	}
	if d := time.Until(s.NextRunAt); d < 50*time.Second || d > 61*time.Second {
		t.Fatalf("next run in %s", d)
	}
	// Pretend the scheduler was down for ten minutes.
	if _, err := pool.Exec(ctx, `UPDATE baton_schedules SET next_run_at = now() - interval '10 minutes'`); err != nil {
		t.Fatal(err)
	}

	// Two transactions race to fire it; the losers skip the locked row.
	var wg sync.WaitGroup
	var fired atomic.Int64
	for range 4 {
		wg.Go(func() {
			_ = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
				n, err := fireSchedules(ctx, tx)
				fired.Add(int64(n))
				return err
			})
		})
	}
	wg.Wait()

	var jobs int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM baton_jobs WHERE kind = 'report'`).Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	after, err := c.Schedules(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if jobs != 1 || fired.Load() != 1 || !after[0].NextRunAt.After(time.Now()) {
		t.Fatalf("jobs=%d fired=%d next=%s", jobs, fired.Load(), after[0].NextRunAt)
	}

	// Firing the same tick again cannot add a second job.
	if _, err := pool.Exec(ctx, `UPDATE baton_schedules SET next_run_at = last_run_at`); err != nil {
		t.Fatal(err)
	}
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { _, err := fireSchedules(ctx, tx); return err }); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM baton_jobs WHERE kind = 'report'`).Scan(&jobs); err != nil || jobs != 1 {
		t.Fatalf("jobs after replay = %d, %v", jobs, err)
	}

	if _, err := c.UpsertSchedule(ctx, ScheduleParams{Name: "bad", Spec: "0 0 30 2 *", Kind: "report"}); err == nil {
		t.Fatal("accepted a schedule that never fires")
	}
}

func TestIdempotencyKeys(t *testing.T) {
	pool := testdb.New(t)
	c := NewClient(pool)
	ctx := context.Background()
	p := EnqueueParams{Kind: "email", Args: map[string]string{"to": "a@example.com"}, IdempotencyKey: "signup-42"}
	first, created, err := c.Enqueue(ctx, p)
	if err != nil || !created {
		t.Fatalf("first: created=%v err=%v", created, err)
	}
	again, created, err := c.Enqueue(ctx, p)
	if err != nil || created || again.ID != first.ID {
		t.Fatalf("repeat: id=%d created=%v err=%v", again.ID, created, err)
	}
	p.Args = map[string]string{"to": "b@example.com"}
	if _, _, err := c.Enqueue(ctx, p); !errors.Is(err, ErrConflict) {
		t.Fatalf("different args: %v", err)
	}
	if _, _, err := c.Enqueue(ctx, EnqueueParams{Kind: "bad kind!"}); err == nil {
		t.Fatal("accepted an invalid kind")
	}
}

func TestEnqueueTxIsAtomicWithTheCallersTransaction(t *testing.T) {
	pool := testdb.New(t)
	c := NewClient(pool)
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.EnqueueTx(ctx, tx, EnqueueParams{Kind: "welcome"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if s, _ := c.Stats(ctx); s.Ready != 0 {
		t.Fatalf("rolled-back job is visible: %+v", s)
	}
}

func TestSilentNodesAreMarkedLostAndCanReturn(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	n := &node{pool: pool, id: "w9", name: "w9", kind: "worker", queues: []string{"default"},
		concurrency: 1, heartbeat: time.Second, log: quiet}
	if err := n.register(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE baton_nodes SET heartbeat_at = now() - interval '5 seconds'`); err != nil {
		t.Fatal(err)
	}
	var lost int
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) (err error) { lost, err = markLostNodes(ctx, tx); return }); err != nil || lost != 1 {
		t.Fatalf("lost = %d, %v", lost, err)
	}
	if err := n.beat(ctx, "active", 0, 0); err != nil {
		t.Fatal(err)
	}
	nodes, err := NewClient(pool).Nodes(ctx)
	if err != nil || len(nodes) != 1 || nodes[0].State != "active" {
		t.Fatalf("nodes = %+v, %v", nodes, err)
	}
	var returned int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM baton_events WHERE kind = 'node_returned'`).Scan(&returned); err != nil || returned != 1 {
		t.Fatalf("node_returned events = %d, %v", returned, err)
	}
}
