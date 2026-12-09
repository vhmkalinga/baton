package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vhmkalinga/baton"
	"github.com/vhmkalinga/baton/internal/demo"
	"github.com/vhmkalinga/baton/internal/pgembed"
)

// The demo uses short leases so that failures are noticed in seconds.
const (
	demoLease     = 6 * time.Second
	demoHeartbeat = 2 * time.Second // a worker is marked lost after three missed beats
	demoLeaderTTL = 5 * time.Second
)

type demoOptions struct {
	common
	addr        string
	workers     int
	concurrency int
	transfers   int
	rounds      int
	exit        bool
	dataDir     string
	logDir      string
}

func runDemo(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Usage: baton demo [flags]

Starts PostgreSQL (embedded, unless --database-url is set), one API server and
several worker processes, enqueues money transfers whose handler writes a
ledger row in its completion transaction, and then attacks the workers: it
kills busy workers with SIGKILL, freezes one with SIGSTOP until its leases
expire, and kills the leader. When every transfer has finished it checks the
ledger: no transfer may be applied twice and none may be lost.

`)
		fs.PrintDefaults()
	}
	var o demoOptions
	o.register(fs)
	fs.StringVar(&o.addr, "addr", "127.0.0.1:8080", "dashboard and API address")
	fs.IntVar(&o.workers, "workers", 4, "worker processes")
	fs.IntVar(&o.concurrency, "concurrency", 4, "jobs each worker runs at once")
	fs.IntVar(&o.transfers, "transfers", 200, "transfer jobs to enqueue")
	fs.IntVar(&o.rounds, "chaos", 6, "chaos rounds: kills, freezes and leader kills (0 for none)")
	fs.BoolVar(&o.exit, "exit", false, "exit when the check is done instead of keeping the dashboard up; the exit code reports the verdict")
	fs.StringVar(&o.dataDir, "data", "", "directory for the embedded database (default: a new temporary directory)")
	fs.StringVar(&o.logDir, "logs", "", "directory for process logs (default: a new temporary directory)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if o.workers < 2 {
		return errors.New("--workers must be at least 2")
	}
	if err := checkProcessControl(); err != nil {
		return err
	}
	return (&demoRun{o: o, out: os.Stdout}).run(ctx)
}

type demoRun struct {
	o      demoOptions
	out    io.Writer
	self   string
	logDir string
	pool   *pgxpool.Pool
	client *baton.Client

	mu       sync.Mutex
	procs    map[string]*exec.Cmd // node id -> live process
	nextID   int
	waiters  sync.WaitGroup
	attacked bool
}

func (d *demoRun) say(format string, args ...any) {
	fmt.Fprintf(d.out, "%s  %s\n", time.Now().Format("15:04:05"), fmt.Sprintf(format, args...))
}

func (d *demoRun) run(ctx context.Context) (err error) {
	if d.self, err = os.Executable(); err != nil {
		return err
	}
	if d.logDir = d.o.logDir; d.logDir == "" {
		if d.logDir, err = os.MkdirTemp("", "baton-demo-logs-"); err != nil {
			return err
		}
	} else if err := os.MkdirAll(d.logDir, 0o755); err != nil {
		return err
	}
	if ln, err := net.Listen("tcp", d.o.addr); err != nil {
		return fmt.Errorf("cannot listen on %s (use --addr): %w", d.o.addr, err)
	} else {
		ln.Close()
	}

	if d.o.databaseURL == "" {
		d.say("starting embedded PostgreSQL %s (first run unpacks it, which takes a moment)", pgembed.Version)
		pg, err := pgembed.Start(pgembed.Options{Dir: d.o.dataDir})
		if err != nil {
			return err
		}
		defer func() {
			d.say("stopping PostgreSQL")
			_ = pg.Stop()
		}()
		d.o.databaseURL = pg.URL
	}
	if d.pool, err = d.o.pool(ctx, 8, "baton-demo"); err != nil {
		return err
	}
	defer d.pool.Close()
	if err := baton.Migrate(ctx, d.pool); err != nil {
		return err
	}
	if err := demo.Setup(ctx, d.pool); err != nil {
		return err
	}
	if g, err := demo.Check(ctx, d.pool); err == nil && g.Transfers > 0 {
		d.say("note: the database already holds %d transfers from an earlier run; they are counted too", g.Transfers)
	}
	d.client = baton.NewClient(d.pool)
	d.procs = map[string]*exec.Cmd{}

	defer d.stopAll()
	d.start("server-1", "server", "--addr", d.o.addr, "--demo", "--chaos", "--coordinate=false",
		"--id", "server-1", "--leader-ttl", demoLeaderTTL.String())
	for range d.o.workers {
		d.startWorker()
	}
	if err := d.waitForWorkers(ctx); err != nil {
		return err
	}
	d.say("dashboard: http://%s   (logs in %s)", d.o.addr, d.logDir)

	batch, err := demo.EnqueueTransfers(ctx, d.client, d.o.transfers, time.Second, 4*time.Second)
	if err != nil {
		return err
	}
	d.say("enqueued %d transfers worth $%.2f; each takes 1-4s and writes one ledger row when it completes",
		batch.Jobs, float64(batch.TotalCents)/100)
	if err := d.enqueueExtras(ctx); err != nil {
		return err
	}

	progressDone := make(chan struct{})
	go d.progress(ctx, progressDone)
	if d.o.rounds > 0 {
		d.chaos(ctx)
	}
	verdictErr := d.waitAndCheck(ctx)
	close(progressDone)
	if ctx.Err() != nil {
		return nil
	}
	if d.o.exit {
		return verdictErr
	}
	d.say("the cluster keeps running; open http://%s to explore, enqueue more transfers or kill workers yourself. Ctrl-C stops everything.", d.o.addr)
	<-ctx.Done()
	return verdictErr
}

// start launches a child process running this binary.
func (d *demoRun) start(id, command string, args ...string) {
	d.mu.Lock()
	stopping := d.procs == nil
	d.mu.Unlock()
	if stopping {
		return
	}
	logFile, err := os.OpenFile(filepath.Join(d.logDir, id+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		d.say("cannot open log for %s: %v", id, err)
		return
	}
	cmd := exec.Command(d.self, append([]string{command}, args...)...)
	cmd.Env = append(os.Environ(), "DATABASE_URL="+d.o.databaseURL, "BATON_PARENT_PID="+strconv.Itoa(os.Getpid()))
	cmd.Stdout, cmd.Stderr = logFile, logFile
	setProcessGroup(cmd)
	if err := cmd.Start(); err != nil {
		logFile.Close()
		d.say("cannot start %s: %v", id, err)
		return
	}
	d.mu.Lock()
	if d.procs == nil { // stopAll began while this process was starting
		d.mu.Unlock()
		_ = killProcess(cmd)
		_ = cmd.Wait()
		logFile.Close()
		return
	}
	d.procs[id] = cmd
	d.mu.Unlock()
	d.waiters.Add(1)
	go func() {
		defer d.waiters.Done()
		_ = cmd.Wait()
		logFile.Close()
		d.mu.Lock()
		if d.procs[id] == cmd {
			delete(d.procs, id)
		}
		d.mu.Unlock()
	}()
}

func (d *demoRun) startWorker() string {
	d.mu.Lock()
	d.nextID++
	id := "worker-" + strconv.Itoa(d.nextID)
	d.mu.Unlock()
	d.start(id, "worker", "--id", id, "--demo", "--chaos",
		"--concurrency", strconv.Itoa(d.o.concurrency),
		"--lease", demoLease.String(), "--heartbeat", demoHeartbeat.String(),
		"--leader-ttl", demoLeaderTTL.String(), "--retry-base", "500ms", "--retry-max", "5s",
		"--shutdown-timeout", "5s")
	return id
}

func (d *demoRun) waitForWorkers(ctx context.Context) error {
	deadline := time.Now().Add(60 * time.Second)
	for {
		var n int
		err := d.pool.QueryRow(ctx, `SELECT count(*) FROM baton_nodes WHERE kind = 'worker' AND state = 'active'
			AND heartbeat_at > now() - interval '10 seconds'`).Scan(&n)
		if err == nil && n >= d.o.workers {
			if l, err := d.client.Leader(ctx); err == nil && l.Valid {
				d.say("%d workers are up; %s won the election for term %d", n, l.NodeID, l.Term)
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("workers did not start; see the logs in %s", d.logDir)
		}
		if err := sleepCtx(ctx, 300*time.Millisecond); err != nil {
			return err
		}
	}
}

func (d *demoRun) enqueueExtras(ctx context.Context) error {
	for range 20 {
		if _, _, err := d.client.Enqueue(ctx, baton.EnqueueParams{
			Kind: "demo.flaky", Args: demo.FlakyArgs{FailRate: 0.5, WorkMS: 400}, MaxAttempts: 8,
		}); err != nil {
			return err
		}
	}
	for range 3 {
		if _, _, err := d.client.Enqueue(ctx, baton.EnqueueParams{Kind: "demo.broken", MaxAttempts: 3}); err != nil {
			return err
		}
	}
	if _, err := d.client.UpsertSchedule(ctx, baton.ScheduleParams{
		Name: "ledger-report", Spec: "@every 10s", Kind: "demo.report",
	}); err != nil {
		return err
	}
	d.say("also enqueued 20 flaky jobs (fail half the time, retried with backoff), 3 that always fail (they end in the dead-letter queue) and a report every 10s")
	return nil
}

// busy returns live worker processes with running jobs, busiest first.
func (d *demoRun) busy(ctx context.Context) ([]string, map[string]int) {
	rows, err := d.pool.Query(ctx, `SELECT worker_id, count(*) FROM baton_jobs WHERE state = 'running' GROUP BY 1`)
	if err != nil {
		return nil, nil
	}
	defer rows.Close()
	counts := map[string]int{}
	for rows.Next() {
		var id string
		var n int
		if rows.Scan(&id, &n) == nil {
			counts[id] = n
		}
	}
	d.mu.Lock()
	var ids []string
	for id := range d.procs {
		if counts[id] > 0 {
			ids = append(ids, id)
		}
	}
	d.mu.Unlock()
	sort.Slice(ids, func(i, j int) bool { return counts[ids[i]] > counts[ids[j]] })
	return ids, counts
}

func (d *demoRun) kill(id, why string, running int) {
	d.mu.Lock()
	cmd := d.procs[id]
	d.mu.Unlock()
	if cmd == nil {
		return
	}
	d.say("CHAOS  SIGKILL %s %s, holding %d running jobs", id, why, running)
	_ = killProcess(cmd)
	time.AfterFunc(2*time.Second, func() {
		d.mu.Lock()
		stopping := d.procs == nil
		d.mu.Unlock()
		if !stopping {
			d.say("        started %s to replace it", d.startWorker())
		}
	})
}

func (d *demoRun) chaos(ctx context.Context) {
	plan := []string{"kill", "freeze", "kill-leader", "kill", "freeze", "kill-two"}
	if err := sleepCtx(ctx, 4*time.Second); err != nil {
		return
	}
	for round := 0; round < d.o.rounds; round++ {
		action := plan[round%len(plan)]
		ids, counts := d.busy(ctx)
		switch action {
		case "kill":
			if len(ids) > 0 {
				d.kill(ids[0], "mid-job", counts[ids[0]])
			}
		case "kill-two":
			for _, id := range ids[:min(2, len(ids))] {
				d.kill(id, "mid-job", counts[id])
			}
		case "kill-leader":
			if l, err := d.client.Leader(ctx); err == nil && l.Valid {
				d.mu.Lock()
				_, ours := d.procs[l.NodeID]
				d.mu.Unlock()
				if ours {
					d.kill(l.NodeID, "(the leader, term "+strconv.FormatInt(l.Term, 10)+")", counts[l.NodeID])
				}
			}
		case "freeze":
			if len(ids) > 0 {
				id := ids[len(ids)/2]
				d.freeze(id, counts[id])
			}
		}
		if ctx.Err() != nil {
			return
		}
		g, err := demo.Check(ctx, d.pool)
		if err == nil && g.Pending == 0 {
			break
		}
		if err := sleepCtx(ctx, 6*time.Second+rand.N(2*time.Second)); err != nil {
			return
		}
	}
}

// freeze stops a worker with SIGSTOP for longer than its lease. The leader
// marks it lost and hands its jobs to others; when it resumes, its handlers
// finish and try to commit, and the database refuses their stale fences.
func (d *demoRun) freeze(id string, running int) {
	d.mu.Lock()
	cmd := d.procs[id]
	d.mu.Unlock()
	if cmd == nil {
		return
	}
	pause := 2*demoLease + 3*time.Second
	d.say("CHAOS  SIGSTOP %s for %s, holding %d running jobs; it will wake up as a zombie", id, pause, running)
	if err := stopProcess(cmd); err != nil {
		d.say("        could not stop %s: %v", id, err)
		return
	}
	time.AfterFunc(pause, func() {
		if err := continueProcess(cmd); err == nil {
			d.say("        SIGCONT %s: it resumes, finishes its old jobs and tries to commit them", id)
		}
	})
}

func (d *demoRun) progress(ctx context.Context, done <-chan struct{}) {
	t := time.NewTicker(3 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case <-t.C:
		}
		g, err := demo.Check(ctx, d.pool)
		if err != nil {
			continue
		}
		st, _ := d.client.Stats(ctx)
		d.say("        %d/%d transfers done, %d running · rescued %d · stale writes refused %d · applied twice %d · lost %d",
			g.Succeeded, g.Transfers, st.Running, g.Rescued, g.FenceRejections, g.Duplicates+g.Orphans, g.Missing)
	}
}

func (d *demoRun) waitAndCheck(ctx context.Context) error {
	deadline := time.Now().Add(5 * time.Minute)
	var g demo.Guarantees
	for {
		var err error
		g, err = demo.Check(ctx, d.pool)
		if err == nil && g.Done() {
			break
		}
		if time.Now().After(deadline) {
			d.say("gave up waiting: %d transfers still unfinished after 5 minutes", g.Pending)
			break
		}
		if err := sleepCtx(ctx, 500*time.Millisecond); err != nil {
			return err
		}
	}
	// Let any zombie that is still frozen wake up and try its late commits,
	// so they are part of the verdict.
	_ = sleepCtx(ctx, 2*demoLease)
	g, err := demo.Check(ctx, d.pool)
	if err != nil {
		return err
	}
	line := "────────────────────────────────────────────────────────────"
	fmt.Fprintln(d.out, line)
	fmt.Fprintf(d.out, "  transfers enqueued            %6d\n", g.Transfers)
	fmt.Fprintf(d.out, "  completed                     %6d\n", g.Succeeded)
	fmt.Fprintf(d.out, "  dead-lettered or cancelled    %6d\n", g.Failed)
	fmt.Fprintf(d.out, "  ledger rows                   %6d   ($%.2f, expected $%.2f)\n", g.LedgerRows, float64(g.LedgerCents)/100, float64(g.ExpectedCents)/100)
	fmt.Fprintf(d.out, "  applied twice                 %6d\n", g.Duplicates+g.Orphans)
	fmt.Fprintf(d.out, "  lost (completed, no ledger)   %6d\n", g.Missing)
	fmt.Fprintf(d.out, "  rescued from dead workers     %6d\n", g.Rescued)
	fmt.Fprintf(d.out, "  stale writes refused          %6d   (%d of them late completions)\n", g.FenceRejections, g.CompletionsLate)
	fmt.Fprintf(d.out, "  workers marked lost           %6d\n", g.NodesLost)
	fmt.Fprintf(d.out, "  leader elections              %6d\n", g.LeaderElections)
	fmt.Fprintln(d.out, line)
	switch {
	case !g.Holds():
		fmt.Fprintln(d.out, "  FAIL  a transfer was applied twice, lost, or applied without completing")
		return errors.New("guarantees violated")
	case g.Pending > 0 || g.Failed > 0:
		fmt.Fprintln(d.out, "  PASS for every finished transfer, but not every transfer completed")
		return errors.New("not every transfer completed")
	default:
		fmt.Fprintln(d.out, "  PASS  every transfer was applied exactly once")
		return nil
	}
}

// stopAll asks every child to shut down and kills the ones that do not.
func (d *demoRun) stopAll() {
	d.mu.Lock()
	procs := d.procs
	d.procs = nil
	d.mu.Unlock()
	for _, cmd := range procs {
		_ = continueProcess(cmd) // a frozen process cannot handle SIGTERM
		_ = terminateProcess(cmd)
	}
	done := make(chan struct{})
	go func() { d.waiters.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		for _, cmd := range procs {
			_ = killProcess(cmd)
		}
		<-done
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
