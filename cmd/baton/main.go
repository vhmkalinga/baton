// Command baton runs Baton's API server and workers, applies migrations,
// enqueues jobs and schedules, and runs a self-contained chaos demo.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vhmkalinga/baton"
	"github.com/vhmkalinga/baton/internal/demo"
	"github.com/vhmkalinga/baton/server"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `Baton is a distributed job queue and scheduler on PostgreSQL.

Usage:
  baton <command> [flags]

Commands:
  server     serve the HTTP API, Prometheus metrics and the live dashboard
  worker     claim and run jobs
  migrate    create or upgrade the database schema
  enqueue    add a job
  schedule   create, update or list recurring jobs
  demo       start PostgreSQL, a server and workers, then kill workers mid-job
             and check that no job was lost or applied twice
  healthcheck  exit 0 if the server at --url is ready (for container health checks)
  version    print the version

The database is taken from --database-url or $DATABASE_URL.
Run "baton <command> -h" for a command's flags.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx = watchParent(ctx)

	var err error
	switch cmd {
	case "server":
		err = runServer(ctx, args)
	case "worker":
		err = runWorker(ctx, args)
	case "migrate":
		err = runMigrate(ctx, args)
	case "enqueue":
		err = runEnqueue(ctx, args)
	case "schedule":
		err = runSchedule(ctx, args)
	case "demo":
		err = runDemo(ctx, args)
	case "healthcheck":
		err = runHealthcheck(ctx, args)
	case "version", "--version", "-v":
		fmt.Println(version)
	case "help", "-h", "--help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "baton: unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "baton:", err)
		os.Exit(1)
	}
}

// watchParent ends ctx when the demo supervisor that started this process
// goes away, so a killed supervisor does not leave workers behind.
func watchParent(ctx context.Context) context.Context {
	if os.Getenv("BATON_PARENT_PID") == "" {
		return ctx
	}
	parent := os.Getppid()
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if os.Getppid() != parent {
					cancel()
					return
				}
			}
		}
	}()
	return ctx
}

// common holds the flags every database command shares.
type common struct {
	databaseURL string
	logLevel    string
	logFormat   string
}

func (c *common) register(fs *flag.FlagSet) {
	fs.StringVar(&c.databaseURL, "database-url", os.Getenv("DATABASE_URL"), "PostgreSQL connection string (default $DATABASE_URL)")
	fs.StringVar(&c.logLevel, "log-level", envOr("BATON_LOG_LEVEL", "info"), "debug, info, warn or error")
	fs.StringVar(&c.logFormat, "log-format", envOr("BATON_LOG_FORMAT", "text"), "text or json")
}

func (c *common) logger(w io.Writer) *slog.Logger {
	var level slog.Level
	if err := level.UnmarshalText([]byte(c.logLevel)); err != nil {
		level = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: level}
	if c.logFormat == "json" {
		return slog.New(slog.NewJSONHandler(w, opts))
	}
	return slog.New(slog.NewTextHandler(w, opts))
}

// pool connects with settings that suit a queue: a session that sits idle
// inside a transaction (a paused process) loses it instead of holding row
// locks forever.
func (c *common) pool(ctx context.Context, maxConns int32, app string) (*pgxpool.Pool, error) {
	if c.databaseURL == "" {
		return nil, errors.New("no database: set --database-url or DATABASE_URL")
	}
	cfg, err := pgxpool.ParseConfig(c.databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database URL: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	rp := cfg.ConnConfig.RuntimeParams
	if rp["application_name"] == "" {
		rp["application_name"] = app
	}
	if rp["idle_in_transaction_session_timeout"] == "" {
		rp["idle_in_transaction_session_timeout"] = "30s"
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	pingCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for {
		if err = pool.Ping(pingCtx); err == nil {
			return pool, nil
		}
		select {
		case <-pingCtx.Done():
			pool.Close()
			return nil, fmt.Errorf("connect to database: %w", err)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func splitList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func runMigrate(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	var c common
	c.register(fs)
	demoTables := fs.Bool("demo", false, "also create the demo ledger table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	pool, err := c.pool(ctx, 2, "baton-migrate")
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := baton.Migrate(ctx, pool); err != nil {
		return err
	}
	if *demoTables {
		if err := demo.Setup(ctx, pool); err != nil {
			return err
		}
	}
	fmt.Println("schema is up to date")
	return nil
}

func runServer(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("server", flag.ContinueOnError)
	var c common
	c.register(fs)
	addr := fs.String("addr", envOr("BATON_ADDR", ":8080"), "listen address")
	token := fs.String("token", os.Getenv("BATON_API_TOKEN"), "bearer token required for requests that change state (default $BATON_API_TOKEN)")
	id := fs.String("id", "", "node id (default: host name plus a random suffix)")
	coordinate := fs.Bool("coordinate", true, "take part in leader election")
	leaderTTL := fs.Duration("leader-ttl", 10*time.Second, "leader lease length")
	retention := fs.Duration("retention", 24*time.Hour, "how long finished jobs and cluster events are kept")
	migrate := fs.Bool("migrate", false, "apply migrations before serving")
	demoMode := fs.Bool("demo", false, "enable the demo panel and endpoints")
	chaos := fs.Bool("chaos", false, "enable endpoints that kill or freeze chaos-enabled workers (demos only)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	log := c.logger(os.Stderr)
	pool, err := c.pool(ctx, 20, "baton-server")
	if err != nil {
		return err
	}
	defer pool.Close()
	if *migrate {
		if err := baton.Migrate(ctx, pool); err != nil {
			return err
		}
	}
	if *demoMode {
		if err := demo.Setup(ctx, pool); err != nil {
			return err
		}
	}
	if *token == "" && *chaos {
		log.Warn("chaos endpoints are enabled without a token; anyone who can reach this server can kill workers")
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	nodeErr := make(chan error, 1)
	go func() {
		nodeErr <- baton.RunNode(ctx, pool, baton.NodeConfig{
			ID: *id, Coordinate: *coordinate, Version: version, Logger: log,
			Coordinator: baton.CoordinatorConfig{LeaderTTL: *leaderTTL, Retention: *retention},
		})
	}()
	srv := server.New(pool, server.Config{Token: *token, Demo: *demoMode, Chaos: *chaos, Version: version, Logger: log})
	err = srv.Run(ctx, *addr)
	cancel()
	if nerr := <-nodeErr; err == nil && nerr != nil && !errors.Is(nerr, context.Canceled) {
		err = nerr
	}
	return err
}

func runWorker(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	var c common
	c.register(fs)
	id := fs.String("id", "", "node id (default: host name plus a random suffix)")
	queues := fs.String("queues", envOr("BATON_QUEUES", "default"), "comma-separated queues to work")
	concurrency := fs.Int("concurrency", 10, "jobs run at once")
	lease := fs.Duration("lease", 30*time.Second, "how long a claim lasts without a heartbeat")
	heartbeat := fs.Duration("heartbeat", 0, "heartbeat interval (default lease/3)")
	jobTimeout := fs.Duration("job-timeout", 5*time.Minute, "timeout for jobs without their own")
	shutdown := fs.Duration("shutdown-timeout", 30*time.Second, "time running jobs get to finish on shutdown")
	retryBase := fs.Duration("retry-base", baton.DefaultBackoff.Base, "first retry delay")
	retryMax := fs.Duration("retry-max", baton.DefaultBackoff.Max, "longest retry delay")
	coordinate := fs.Bool("coordinate", true, "take part in leader election")
	leaderTTL := fs.Duration("leader-ttl", 10*time.Second, "leader lease length")
	demoMode := fs.Bool("demo", false, "register the demo job handlers")
	chaos := fs.Bool("chaos", false, "obey kill and freeze commands from the dashboard (demos only)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	log := c.logger(os.Stderr)
	pool, err := c.pool(ctx, int32(*concurrency+5), "baton-worker")
	if err != nil {
		return err
	}
	defer pool.Close()

	handlers := map[string]baton.Handler{}
	if *demoMode {
		if err := demo.Setup(ctx, pool); err != nil {
			return err
		}
		for k, h := range demo.Handlers(pool) {
			handlers[k] = h
		}
	}
	backoff := baton.Backoff{Base: *retryBase, Max: *retryMax}
	w, err := baton.NewWorker(pool, handlers, baton.WorkerConfig{
		ID: *id, Queues: splitList(*queues), Concurrency: *concurrency,
		LeaseTTL: *lease, Heartbeat: *heartbeat, JobTimeout: *jobTimeout, ShutdownTimeout: *shutdown,
		Backoff: backoff, Coordinate: *coordinate, Chaos: *chaos, Version: version, Logger: log,
		Coordinator: baton.CoordinatorConfig{LeaderTTL: *leaderTTL, Backoff: backoff},
	})
	if err != nil {
		return err
	}
	if len(handlers) == 0 {
		log.Warn("no job handlers registered; this worker will fail every job it claims. " +
			"Use --demo for the demo handlers, or embed baton as a library to register your own")
	}
	return w.Run(ctx)
}

func runEnqueue(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("enqueue", flag.ContinueOnError)
	var c common
	c.register(fs)
	kind := fs.String("kind", "", "job kind (required)")
	argsJSON := fs.String("args", "{}", "job arguments as JSON")
	queue := fs.String("queue", "", "queue (default \"default\")")
	priority := fs.Int("priority", 0, "priority, -100 to 100; higher runs first")
	maxAttempts := fs.Int("max-attempts", 0, "attempts before the job is dead-lettered (default 5)")
	delay := fs.Duration("delay", 0, "run no earlier than this long from now")
	timeout := fs.Duration("timeout", 0, "per-attempt timeout")
	key := fs.String("key", "", "idempotency key")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *kind == "" {
		return errors.New("--kind is required")
	}
	if !json.Valid([]byte(*argsJSON)) {
		return errors.New("--args must be valid JSON")
	}
	pool, err := c.pool(ctx, 2, "baton-cli")
	if err != nil {
		return err
	}
	defer pool.Close()
	p := baton.EnqueueParams{
		Kind: *kind, Args: json.RawMessage(*argsJSON), Queue: *queue, Priority: *priority,
		MaxAttempts: *maxAttempts, Timeout: *timeout, IdempotencyKey: *key,
	}
	if *delay > 0 {
		p.RunAt = time.Now().Add(*delay)
	}
	job, created, err := baton.NewClient(pool).Enqueue(ctx, p)
	if err != nil {
		return err
	}
	if !created {
		fmt.Fprintf(os.Stderr, "a job with idempotency key %q already exists\n", *key)
	}
	return json.NewEncoder(os.Stdout).Encode(job)
}

func runSchedule(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("schedule", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), "Usage: baton schedule [flags]           create or update a schedule\n       baton schedule list [flags]      list schedules")
		fs.PrintDefaults()
	}
	var c common
	c.register(fs)
	name := fs.String("name", "", "schedule name (required)")
	spec := fs.String("spec", "", `cron expression, macro such as @hourly, or "@every 30s" (required)`)
	tz := fs.String("tz", "UTC", "IANA time zone the spec is read in")
	kind := fs.String("kind", "", "job kind (required)")
	argsJSON := fs.String("args", "{}", "job arguments as JSON")
	queue := fs.String("queue", "", "queue")
	maxAttempts := fs.Int("max-attempts", 0, "attempts per run")
	paused := fs.Bool("paused", false, "create the schedule paused")
	list := len(args) > 0 && args[0] == "list"
	if list {
		args = args[1:]
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	pool, err := c.pool(ctx, 2, "baton-cli")
	if err != nil {
		return err
	}
	defer pool.Close()
	client := baton.NewClient(pool)
	if list {
		schedules, err := client.Schedules(ctx)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "NAME\tSPEC\tKIND\tENABLED\tNEXT RUN")
		for _, s := range schedules {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%t\t%s\n", s.Name, s.Spec, s.Kind, s.Enabled, s.NextRunAt.Format(time.RFC3339))
		}
		return tw.Flush()
	}
	if *name == "" || *spec == "" || *kind == "" {
		return errors.New("--name, --spec and --kind are required")
	}
	if !json.Valid([]byte(*argsJSON)) {
		return errors.New("--args must be valid JSON")
	}
	s, err := client.UpsertSchedule(ctx, baton.ScheduleParams{
		Name: *name, Spec: *spec, Timezone: *tz, Kind: *kind, Args: json.RawMessage(*argsJSON),
		Queue: *queue, MaxAttempts: *maxAttempts, Paused: *paused,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(s)
}

// runHealthcheck asks a server whether it is ready. Container images have no
// shell or curl, so the binary checks itself.
func runHealthcheck(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	url := fs.String("url", "http://127.0.0.1:8080/readyz", "readiness URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, *url, nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("not ready: %s", res.Status)
	}
	return nil
}
