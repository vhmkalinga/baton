package baton

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler runs one job. Return nil on success, an error to retry with
// backoff, or Permanent(err) to send the job straight to the dead-letter
// queue. ctx is cancelled when the job times out, when the worker learns it
// lost the job's lease, and when a graceful shutdown runs out of time.
//
// Execution is at-least-once: a job whose worker dies is run again. Make side
// effects in the same database transactional with Job.Complete, and make
// external ones idempotent, for example by sending the job ID as an
// idempotency key.
type Handler func(ctx context.Context, job *Job) error

// WorkerConfig configures a Worker. Zero values get the defaults shown.
type WorkerConfig struct {
	ID              string        // default: Name plus a random suffix
	Name            string        // default: host name
	Queues          []string      // default ["default"]
	Concurrency     int           // jobs run at once, default 10
	LeaseTTL        time.Duration // how long a claim lasts without a heartbeat, default 30s
	Heartbeat       time.Duration // default LeaseTTL/3
	PollInterval    time.Duration // fallback when no notification arrives, default 1s
	JobTimeout      time.Duration // for jobs without their own timeout, default 5m
	ShutdownTimeout time.Duration // time running jobs get to finish on shutdown, default 30s
	Backoff         Backoff       // default DefaultBackoff
	Coordinate      bool          // take part in leader election
	Coordinator     CoordinatorConfig
	Chaos           bool // obey kill and freeze commands from the dashboard (demos only)
	Version         string
	Logger          *slog.Logger
}

func (c *WorkerConfig) setDefaults() error {
	if c.Name == "" {
		c.Name = defaultName("worker")
	}
	if c.ID == "" {
		c.ID = c.Name + "-" + randomSuffix()
	}
	if len(c.Queues) == 0 {
		c.Queues = []string{"default"}
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 10
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = 30 * time.Second
	}
	if c.Heartbeat <= 0 {
		c.Heartbeat = c.LeaseTTL / 3
	}
	if c.Heartbeat*2 > c.LeaseTTL {
		return fmt.Errorf("baton: heartbeat (%s) must be at most half the lease TTL (%s)", c.Heartbeat, c.LeaseTTL)
	}
	if c.PollInterval <= 0 {
		c.PollInterval = time.Second
	}
	if c.JobTimeout <= 0 {
		c.JobTimeout = 5 * time.Minute
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = 30 * time.Second
	}
	if c.Backoff.Base <= 0 {
		c.Backoff = DefaultBackoff
	}
	if c.Coordinator.Backoff.Base <= 0 {
		c.Coordinator.Backoff = c.Backoff
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return nil
}

// Worker claims and runs jobs.
type Worker struct {
	pool     *pgxpool.Pool
	cfg      WorkerConfig
	handlers map[string]Handler
	log      *slog.Logger
	node     *node
	coord    *Coordinator
	gate     pauseGate

	mu      sync.Mutex
	running map[int64]*execution // by fencing token, which is unique per claim
	wake    chan struct{}

	processed atomic.Int64
	failed    atomic.Int64
	draining  atomic.Bool
}

// NewWorker returns a worker that runs handlers by job kind.
func NewWorker(pool *pgxpool.Pool, handlers map[string]Handler, cfg WorkerConfig) (*Worker, error) {
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	log := cfg.Logger.With("node", cfg.ID)
	w := &Worker{
		pool:     pool,
		cfg:      cfg,
		handlers: handlers,
		log:      log,
		running:  map[int64]*execution{},
		wake:     make(chan struct{}, 1),
	}
	w.node = &node{pool: pool, id: cfg.ID, name: cfg.Name, kind: "worker", queues: cfg.Queues,
		concurrency: cfg.Concurrency, heartbeat: cfg.Heartbeat, lease: cfg.LeaseTTL, elect: cfg.Coordinate, chaos: cfg.Chaos,
		version: cfg.Version, log: log}
	if cfg.Coordinate {
		w.coord = NewCoordinator(pool, cfg.ID, cfg.Coordinator, log)
		w.coord.gate = &w.gate
	}
	return w, nil
}

// ID returns the worker's node ID.
func (w *Worker) ID() string { return w.cfg.ID }

// Coordinator returns the worker's coordinator, or nil if it does not take
// part in leader election.
func (w *Worker) Coordinator() *Coordinator { return w.coord }

type execution struct {
	worker    *Worker
	job       *Job
	cancel    context.CancelCauseFunc
	timeout   time.Duration
	started   time.Time
	result    atomic.Pointer[json.RawMessage]
	finishing atomic.Bool // the handler returned; the outcome is being written
	completed atomic.Bool // the outcome was written
	leaseLost atomic.Bool // a fenced write was rejected
}

var (
	errShutdown   = errors.New("worker shut down before the job finished")
	errJobTimeout = errors.New("job timed out")
)

type effectError struct{ err error }

func (e *effectError) Error() string { return e.err.Error() }
func (e *effectError) Unwrap() error { return e.err }

// Complete records the job as succeeded and runs effect in the same
// transaction, after checking that this worker still holds the job's fencing
// token. If the lease was lost, nothing is written and ErrLeaseLost is
// returned; if effect fails, nothing is written and its error is returned.
// Either way the handler should return the error. Use it for side effects in
// the same database: they then happen exactly once.
func (j *Job) Complete(ctx context.Context, effect func(ctx context.Context, tx pgx.Tx) error) error {
	if j.run == nil {
		return errors.New("baton: Complete can only be called from a handler")
	}
	if j.run.completed.Load() {
		return errors.New("baton: job already completed")
	}
	return j.run.worker.complete(context.WithoutCancel(ctx), j.run, effect)
}

// SetResult stores a JSON-encodable value with the job when it succeeds.
func (j *Job) SetResult(v any) error {
	if j.run == nil {
		return errors.New("baton: SetResult can only be called from a handler")
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	raw := json.RawMessage(b)
	j.run.result.Store(&raw)
	return nil
}

// Run claims and runs jobs until ctx is cancelled, then shuts down
// gracefully: it stops claiming, lets running jobs finish for up to
// ShutdownTimeout and returns any that are still running to the queue.
func (w *Worker) Run(ctx context.Context) error {
	if err := w.node.register(ctx); err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	w.log.Info("worker started", "queues", w.cfg.Queues, "concurrency", w.cfg.Concurrency,
		"lease_ttl", w.cfg.LeaseTTL, "heartbeat", w.cfg.Heartbeat, "coordinate", w.cfg.Coordinate)

	jobsCtx, cancelJobs := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelJobs(nil)
	bgCtx, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	var background sync.WaitGroup
	background.Go(func() { w.listen(bgCtx) })
	background.Go(func() { w.heartbeatLoop(bgCtx) })
	if w.coord != nil {
		background.Go(func() { w.coord.Run(bgCtx) })
	}

	w.fetchLoop(ctx, jobsCtx)

	// Keep heartbeating while running jobs finish, so their leases stay valid.
	w.draining.Store(true)
	n := w.runningCount()
	w.log.Info("shutting down", "running", n)
	stateCtx, cancel := context.WithTimeout(bgCtx, 3*time.Second)
	_ = w.node.setState(stateCtx, "draining", fmt.Sprintf("%s is shutting down with %d running jobs", w.cfg.ID, n))
	cancel()
	if !w.waitIdle(w.cfg.ShutdownTimeout) {
		w.log.Warn("shutdown timeout reached; returning unfinished jobs to the queue", "running", w.runningCount())
		cancelJobs(errShutdown)
		w.waitIdle(10 * time.Second)
	}

	stopBackground()
	background.Wait()
	stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := w.node.setState(stopCtx, "stopped", w.cfg.ID+" stopped cleanly"); err != nil {
		w.log.Warn("could not record shutdown", "err", err)
	}
	w.log.Info("worker stopped")
	return nil
}

func (w *Worker) runningCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.running)
}

func (w *Worker) waitIdle(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for w.runningCount() > 0 {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(20 * time.Millisecond)
	}
	return true
}

func (w *Worker) signalWake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *Worker) fetchLoop(ctx, jobsCtx context.Context) {
	poll := time.NewTicker(w.cfg.PollInterval)
	defer poll.Stop()
	failures := 0
	for ctx.Err() == nil {
		if !w.gate.paused() {
			if free := w.cfg.Concurrency - w.runningCount(); free > 0 {
				jobs, err := w.claim(ctx, free)
				if err != nil {
					if failures++; failures == 1 || failures%30 == 0 {
						w.log.Error("claim failed", "err", err, "failures", failures)
					}
				} else {
					failures = 0
					for _, job := range jobs {
						w.start(jobsCtx, job)
					}
					if len(jobs) == free {
						continue // there may be more waiting
					}
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-w.wake:
		case <-poll.C:
		}
	}
}

// claimSQL takes up to $2 due jobs from the given queues. SKIP LOCKED lets
// many workers claim at once without waiting on each other or taking the same
// row; each claim gets a new fencing token and a lease measured on the
// database clock, so clock skew between machines does not matter.
const claimSQL = `
WITH next AS (
	SELECT id FROM baton_jobs
	WHERE state IN ('scheduled', 'available', 'retryable') AND run_at <= now() AND queue = ANY($1::text[])
	ORDER BY priority DESC, run_at, id
	LIMIT $2
	FOR UPDATE SKIP LOCKED
), claimed AS (
	UPDATE baton_jobs j SET
		state = 'running', attempt = j.attempt + 1, fence = nextval('baton_fence'), worker_id = $3,
		lease_expires_at = now() + make_interval(secs => $4), attempted_at = now(), finished_at = NULL,
		updated_at = now()
	FROM next WHERE j.id = next.id
	RETURNING j.*
), event AS (
	INSERT INTO baton_events (kind, job_id, node_id, attempt, fence, message)
	SELECT 'claimed', id, worker_id, attempt, fence,
	       'attempt ' || attempt || ' of ' || max_attempts || ' on ' || worker_id || ' under fence ' || fence
	FROM claimed
)
SELECT ` + jobColumns + ` FROM claimed ORDER BY priority DESC, run_at, id`

func (w *Worker) claim(ctx context.Context, n int) ([]*Job, error) {
	// If the claim committed but its reply were lost to a cancellation, the
	// jobs would sit leased until their leases expire, so do not cancel it.
	qctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	rows, err := w.pool.Query(qctx, claimSQL, w.cfg.Queues, n, w.cfg.ID, w.cfg.LeaseTTL.Seconds())
	if err != nil {
		return nil, err
	}
	return collectJobs(rows)
}

func (w *Worker) start(jobsCtx context.Context, job *Job) {
	ctx, cancel := context.WithCancelCause(jobsCtx)
	timeout := w.cfg.JobTimeout
	if job.TimeoutSeconds != nil {
		timeout = time.Duration(*job.TimeoutSeconds) * time.Second
	}
	ex := &execution{worker: w, job: job, cancel: cancel, timeout: timeout, started: time.Now()}
	job.run = ex
	w.mu.Lock()
	w.running[*job.Fence] = ex
	w.mu.Unlock()
	w.log.Debug("claimed job", "job", job.ID, "kind", job.Kind, "attempt", job.Attempt, "fence", *job.Fence)
	go w.execute(ctx, ex)
}

func (w *Worker) execute(ctx context.Context, ex *execution) {
	defer func() {
		ex.cancel(nil)
		w.mu.Lock()
		delete(w.running, *ex.job.Fence)
		w.mu.Unlock()
		w.signalWake()
	}()
	timer := time.AfterFunc(ex.timeout, func() { ex.cancel(errJobTimeout) })
	err := w.invoke(ctx, ex.job)
	timer.Stop()
	ex.finishing.Store(true)
	w.finalize(ctx, ex, err)
}

func (w *Worker) invoke(ctx context.Context, job *Job) (err error) {
	handler, ok := w.handlers[job.Kind]
	if !ok {
		return fmt.Errorf("no handler for kind %q on %s", job.Kind, w.cfg.ID)
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v\n%s", r, truncate(string(debug.Stack()), 2000))
		}
	}()
	return handler(ctx, job)
}

func (w *Worker) finalize(ctx context.Context, ex *execution, err error) {
	if ex.completed.Load() || ex.leaseLost.Load() {
		return
	}
	// The outcome must be written even though the job's context is done.
	wctx := context.WithoutCancel(ctx)
	cause := context.Cause(ctx)
	switch {
	case err == nil:
		_ = w.complete(wctx, ex, nil)
	case errors.Is(cause, errShutdown):
		w.release(wctx, ex)
	case errors.Is(cause, errJobTimeout):
		w.fail(wctx, ex, fmt.Errorf("timed out after %s: %w", ex.timeout, err))
	default:
		w.fail(wctx, ex, err)
	}
}

func (w *Worker) complete(ctx context.Context, ex *execution, effect func(context.Context, pgx.Tx) error) error {
	job := ex.job
	if err := w.gate.wait(ctx); err != nil {
		return err
	}
	if ex.leaseLost.Load() {
		return ErrLeaseLost
	}
	var result json.RawMessage
	if r := ex.result.Load(); r != nil {
		result = *r
	}
	elapsed := time.Since(ex.started)

	rejected := false
	err := w.retryTransient(ctx, func() error {
		rejected = false
		return pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
			// The fenced update comes first: it locks the row, so the leader
			// cannot revoke the lease between this check and the commit.
			tag, err := tx.Exec(ctx, `UPDATE baton_jobs SET state = 'succeeded', finished_at = now(), updated_at = now(),
				fence = NULL, lease_expires_at = NULL, result = $3
				WHERE id = $1 AND fence = $2 AND state = 'running'`, job.ID, *job.Fence, result)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				rejected = true
				return ErrLeaseLost
			}
			if effect != nil {
				if err := effect(ctx, tx); err != nil {
					return &effectError{err}
				}
			}
			return insertEvent(ctx, tx, "succeeded", job.ID, w.cfg.ID, job.Attempt, *job.Fence,
				fmt.Sprintf("succeeded on %s in %s", w.cfg.ID, elapsed.Round(time.Millisecond)))
		})
	})
	if rejected {
		w.rejected(ctx, ex, "completion")
		return ErrLeaseLost
	}
	if err != nil {
		var effectErr *effectError
		if errors.As(err, &effectErr) {
			return effectErr.err
		}
		w.log.Error("could not record success; the lease will expire and the job will run again", "job", job.ID, "err", err)
		return err
	}
	ex.completed.Store(true)
	w.processed.Add(1)
	w.log.Debug("job succeeded", "job", job.ID, "kind", job.Kind, "elapsed", elapsed)
	return nil
}

func (w *Worker) fail(ctx context.Context, ex *execution, cause error) {
	job := ex.job
	if err := w.gate.wait(ctx); err != nil || ex.leaseLost.Load() {
		return
	}
	permanent := IsPermanent(cause)
	delay := w.cfg.Backoff.Delay(job.Attempt)
	msg := truncate(cause.Error(), 4000)

	rejected := false
	var state State
	err := w.retryTransient(ctx, func() error {
		rejected = false
		return pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
			err := tx.QueryRow(ctx, `UPDATE baton_jobs SET
				state = CASE WHEN $3 OR attempt >= max_attempts THEN 'dead' ELSE 'retryable' END,
				run_at = CASE WHEN $3 OR attempt >= max_attempts THEN run_at ELSE now() + make_interval(secs => $4) END,
				finished_at = CASE WHEN $3 OR attempt >= max_attempts THEN now() END,
				fence = NULL, lease_expires_at = NULL, last_error = $5, updated_at = now()
				WHERE id = $1 AND fence = $2 AND state = 'running'
				RETURNING state`, job.ID, *job.Fence, permanent, delay.Seconds(), msg).Scan(&state)
			if errors.Is(err, pgx.ErrNoRows) {
				rejected = true
				return ErrLeaseLost
			}
			if err != nil {
				return err
			}
			kind := "failed"
			text := fmt.Sprintf("attempt %d of %d failed, retry in %s: %s", job.Attempt, job.MaxAttempts, delay.Round(time.Millisecond), firstLine(msg))
			if state == StateDead {
				kind = "dead_lettered"
				reason := "no attempts left"
				if permanent {
					reason = "permanent error"
				}
				text = fmt.Sprintf("attempt %d of %d failed (%s), moved to dead letters: %s", job.Attempt, job.MaxAttempts, reason, firstLine(msg))
			}
			return insertEvent(ctx, tx, kind, job.ID, w.cfg.ID, job.Attempt, *job.Fence, text)
		})
	})
	switch {
	case rejected:
		w.rejected(ctx, ex, "failure report")
	case err != nil:
		w.log.Error("could not record failure; the lease will expire and the job will run again", "job", job.ID, "err", err)
	default:
		w.failed.Add(1)
		w.log.Info("job failed", "job", job.ID, "kind", job.Kind, "attempt", job.Attempt, "state", state, "err", firstLine(msg))
	}
}

// release returns an unfinished job to the queue during shutdown without
// counting the interrupted attempt.
func (w *Worker) release(ctx context.Context, ex *execution) {
	job := ex.job
	err := pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE baton_jobs SET state = 'available', attempt = greatest(attempt - 1, 0),
			run_at = now(), fence = NULL, lease_expires_at = NULL, updated_at = now()
			WHERE id = $1 AND fence = $2 AND state = 'running'`, job.ID, *job.Fence)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_notify('baton_jobs', '')`); err != nil {
			return err
		}
		return insertEvent(ctx, tx, "released", job.ID, w.cfg.ID, job.Attempt, *job.Fence,
			w.cfg.ID+" shut down before the job finished; it is back in the queue")
	})
	if err != nil {
		w.log.Error("could not release job; its lease will expire instead", "job", job.ID, "err", err)
	}
}

// rejected records that the database refused a write because this worker's
// fencing token is stale: proof that a presumed-dead worker cannot finish a
// job that was handed to someone else.
func (w *Worker) rejected(ctx context.Context, ex *execution, what string) {
	ex.leaseLost.Store(true)
	job := ex.job
	var state State
	var fence *int64
	var owner *string
	now := "the job no longer exists"
	if err := w.pool.QueryRow(ctx, `SELECT state, fence, worker_id FROM baton_jobs WHERE id = $1`, job.ID).Scan(&state, &fence, &owner); err == nil {
		switch {
		case state == StateRunning && fence != nil && owner != nil:
			now = fmt.Sprintf("it is running under fence %d on %s", *fence, *owner)
		case state == StateSucceeded:
			now = "it already succeeded under a newer fence"
		default:
			now = "it is " + string(state)
		}
	}
	msg := fmt.Sprintf("%s from %s rejected: fence %d is stale, %s", what, w.cfg.ID, *job.Fence, now)
	if err := insertEvent(ctx, w.pool, "fence_rejected", job.ID, w.cfg.ID, job.Attempt, *job.Fence, msg); err != nil {
		w.log.Warn("could not record rejected write", "err", err)
	}
	w.log.Warn("stale write rejected by fencing token", "job", job.ID, "fence", *job.Fence, "write", what, "now", now)
}

// retryTransient retries fn on connection errors for up to one lease TTL.
// Retrying a fenced write is safe: if the first try committed, the retry is
// rejected by the fence instead of applying twice.
func (w *Worker) retryTransient(ctx context.Context, fn func() error) error {
	deadline := time.Now().Add(w.cfg.LeaseTTL)
	delay := 100 * time.Millisecond
	for {
		err := fn()
		if err == nil || !isTransient(err) || time.Now().Add(delay).After(deadline) {
			return err
		}
		w.log.Warn("database write failed; retrying", "err", err, "in", delay)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(delay):
		}
		delay *= 2
	}
}

func isTransient(err error) bool {
	if errors.Is(err, ErrLeaseLost) {
		return false
	}
	var effectErr *effectError
	if errors.As(err, &effectErr) {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return strings.HasPrefix(pgErr.Code, "08") || strings.HasPrefix(pgErr.Code, "57P") ||
			pgErr.Code == "40001" || pgErr.Code == "40P01"
	}
	return true // network errors
}

func (w *Worker) heartbeatLoop(ctx context.Context) {
	t := time.NewTicker(w.cfg.Heartbeat)
	defer t.Stop()
	lastOK := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if w.gate.paused() {
			continue
		}
		// After a long pause or outage our leases have expired on the
		// database clock too; stop work that someone else may now be doing.
		if since := time.Since(lastOK); since > w.cfg.LeaseTTL {
			w.abandonAll(since)
		}
		if err := w.beat(ctx); err != nil {
			if ctx.Err() == nil {
				w.log.Warn("heartbeat failed", "err", err)
			}
			continue
		}
		lastOK = time.Now()
	}
}

func (w *Worker) abandonAll(since time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, ex := range w.running {
		if !ex.finishing.Load() {
			ex.cancel(ErrLeaseLost)
		}
	}
	if len(w.running) > 0 {
		w.log.Warn("no heartbeat succeeded within the lease TTL; cancelling running jobs", "since", since, "jobs", len(w.running))
	}
}

// beat extends the lease of every running job and records the node's
// heartbeat. A lease that cannot be extended was revoked by the leader, and
// its job is cancelled.
func (w *Worker) beat(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, w.cfg.LeaseTTL/2)
	defer cancel()

	w.mu.Lock()
	execs := make([]*execution, 0, len(w.running))
	ids := make([]int64, 0, len(w.running))
	fences := make([]int64, 0, len(w.running))
	for fence, ex := range w.running {
		execs = append(execs, ex)
		ids = append(ids, ex.job.ID)
		fences = append(fences, fence)
	}
	w.mu.Unlock()

	if len(execs) > 0 {
		rows, err := w.pool.Query(ctx, `UPDATE baton_jobs j SET lease_expires_at = now() + make_interval(secs => $3)
			FROM unnest($1::bigint[], $2::bigint[]) AS t(id, fence)
			WHERE j.id = t.id AND j.fence = t.fence AND j.state = 'running'
			RETURNING j.fence`, ids, fences, w.cfg.LeaseTTL.Seconds())
		if err != nil {
			return err
		}
		kept, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return err
		}
		held := make(map[int64]bool, len(kept))
		for _, f := range kept {
			held[f] = true
		}
		for _, ex := range execs {
			if !held[*ex.job.Fence] && !ex.finishing.Load() {
				w.log.Warn("lease lost; cancelling job", "job", ex.job.ID, "fence", *ex.job.Fence)
				ex.cancel(ErrLeaseLost)
			}
		}
	}

	state := "active"
	if w.draining.Load() {
		state = "draining"
	}
	return w.node.beat(ctx, state, w.processed.Load(), w.failed.Load())
}

// listen wakes the fetch loop when jobs are inserted and receives chaos
// commands. It uses its own connection so LISTEN state never returns to the
// pool.
func (w *Worker) listen(ctx context.Context) {
	for ctx.Err() == nil {
		err := w.listenOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		w.log.Warn("notification listener stopped; reconnecting", "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

func (w *Worker) listenOnce(ctx context.Context) error {
	conn, err := pgx.ConnectConfig(ctx, w.pool.Config().ConnConfig.Copy())
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	for _, channel := range []string{"baton_jobs", "baton_chaos"} {
		if _, err := conn.Exec(ctx, "LISTEN "+channel); err != nil {
			return err
		}
	}
	w.signalWake() // catch up on anything inserted while we were not listening
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		switch n.Channel {
		case "baton_jobs":
			w.signalWake()
		case "baton_chaos":
			w.chaos(n.Payload)
		}
	}
}

// ChaosCommand is sent on the baton_chaos channel to a worker started with
// Chaos enabled.
type ChaosCommand struct {
	Node    string  `json:"node"`
	Action  string  `json:"action"`            // "kill" or "freeze"
	Seconds float64 `json:"seconds,omitempty"` // for freeze
}

func (w *Worker) chaos(payload string) {
	var cmd ChaosCommand
	if !w.cfg.Chaos || json.Unmarshal([]byte(payload), &cmd) != nil || cmd.Node != w.cfg.ID {
		return
	}
	switch cmd.Action {
	case "kill":
		w.log.Warn("chaos: killing this process with SIGKILL", "running", w.runningCount())
		if p, err := os.FindProcess(os.Getpid()); err == nil {
			_ = p.Kill()
		}
		time.Sleep(time.Second)
		os.Exit(137)
	case "freeze":
		d := time.Duration(min(max(cmd.Seconds, 1), 300) * float64(time.Second))
		w.log.Warn("chaos: freezing heartbeats and database writes", "for", d)
		w.gate.pause(d)
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return truncate(line, 300)
}
