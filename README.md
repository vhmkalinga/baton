# Baton

A distributed job queue and scheduler written from scratch in Go on PostgreSQL. It has delayed and recurring jobs, retries with backoff, a dead-letter queue, worker heartbeats, leader election, and a live dashboard pushed over WebSockets.

The point of it is one claim, which the demo tests by force: **you can kill workers in the middle of a job, and no job is lost and none takes effect twice.**

```mermaid
flowchart LR
  C[Clients, CLI] -->|enqueue| PG[(PostgreSQL)]
  W1[Worker] <-->|"claim: FOR UPDATE SKIP LOCKED<br/>heartbeat: extend leases<br/>complete: fenced write"| PG
  W2[Worker, leader] <--> PG
  W3[Worker] <--> PG
  S[API server] <--> PG
  PG -.->|LISTEN / NOTIFY| W1 & W2 & W3 & S
  B[Browser] <-->|WebSocket snapshots| S
```

## The demo

```bash
go run ./cmd/baton demo
```

It needs only Go 1.26 or newer. With no `--database-url` it downloads and starts an embedded PostgreSQL 18 (about 70 MB, cached in `~/.embedded-postgres-go`). It then starts one API server and four worker processes and enqueues 200 money transfers. Each transfer works for one to four seconds, then writes a ledger row in the same transaction that marks the job done. While the transfers run, the supervisor attacks the workers:

- **SIGKILL a busy worker.** Its leases stop being renewed. The leader notices, takes the jobs back and gives them to other workers.
- **SIGSTOP a busy worker for longer than its lease, then SIGCONT it.** This is the dangerous case, the *zombie*. While it is frozen, its jobs are rescued and finished elsewhere. When it wakes, its handlers finish their old work and try to commit. The database refuses, because their fencing token is stale.
- **SIGKILL the leader.** Another worker wins the next term within seconds.

Open http://127.0.0.1:8080 to watch it happen. When every transfer has finished, the supervisor checks the ledger. This is a real run:

```text
00:35:13  CHAOS  SIGSTOP worker-7 for 15s, holding 4 running jobs; it will wake up as a zombie
00:35:20  CHAOS  SIGKILL worker-6 mid-job, holding 4 running jobs
00:35:20  CHAOS  SIGKILL worker-3 mid-job, holding 4 running jobs
00:35:28          SIGCONT worker-7: it resumes, finishes its old jobs and tries to commit them
────────────────────────────────────────────────────────────
  transfers enqueued               200
  completed                        200
  dead-lettered or cancelled         0
  ledger rows                      200   ($105947.89, expected $105947.89)
  applied twice                      0
  lost (completed, no ledger)        0
  rescued from dead workers         26
  stale writes refused               8   (8 of them late completions)
  workers marked lost                7
  leader elections                   2
────────────────────────────────────────────────────────────
  PASS  every transfer was applied exactly once
```

The dashboard has **Kill** and **Freeze** buttons on each worker, so you can do this by hand as well. `--exit` makes the demo exit when the check is done, with exit code 1 if anything was lost or applied twice. CI runs it that way on every change. `baton demo -h` lists the knobs: workers, concurrency, transfers and chaos rounds.

![The dashboard during the demo: the exactly-once ledger, workers with their leases, and the event feed](docs/dashboard.jpg)

## How it works

| Concern | Mechanism |
| --- | --- |
| Claiming | One statement selects ready jobs `FOR UPDATE SKIP LOCKED`, marks them running and records a claim event. Two workers never get the same job, and neither waits for the other. |
| Leases | A claim lasts `--lease` (default 30s), measured on the database's clock. Each heartbeat renews the leases of every job the worker holds, in one statement. |
| Fencing | Every claim takes a fresh number from a sequence. Completion, failure and release all say `WHERE id = $1 AND fence = $2 AND state = 'running'`. A worker whose job was taken away cannot write it any more. |
| Exactly-once effects | `job.Complete(ctx, fn)` runs `fn` in the transaction that marks the job done, after the fenced update has locked the row. Writes in that transaction commit if and only if the job completes. |
| Rescue | The leader returns jobs with expired leases to the queue, with backoff, or dead-letters them when they are out of attempts. |
| Retries | Exponential backoff with jitter (`--retry-base`, `--retry-max`). `baton.Permanent(err)` skips the retries. Panics and timeouts count as failures. |
| Dead letters | Jobs out of attempts stay in state `dead` with their last error, until retried or deleted from the API or the dashboard. |
| Recurring jobs | Cron expressions (five fields, macros, `@every`, time zones, DST-aware) parsed by a small [parser written for this](internal/cron). Each tick is enqueued with an idempotency key, so it runs once even if two leaders overlap. |
| Leader election | A lease row with a term number that only increases. Leader duties run in transactions that re-check the term, so a deposed leader's work is refused. |
| Membership | Nodes heartbeat. The leader marks a node lost after three missed heartbeats; a lost node that comes back records that it returned. |
| Self-fencing | A worker that cannot heartbeat for a whole lease cancels its own jobs: it must assume they were given away. |
| Shutdown | SIGTERM stops claiming, lets running jobs finish for `--shutdown-timeout`, then releases the rest without spending an attempt. |
| Wake-ups | Postgres `LISTEN/NOTIFY` wakes workers on enqueue and pushes dashboard updates; polling is the fallback. |

The reasoning behind these choices, and what happens in each failure, is in the [design notes](docs/design.md).

### What exactly-once means here

Execution is **at-least-once**: a handler can run again if its worker vanished after doing some of the work. That cannot be avoided by any queue. Effects become exactly-once in two ways:

1. **Effects in the same database** go inside `job.Complete`. The demo's ledger works like this, and it is what the demo checks.
2. **Effects elsewhere**, such as a payment API, need that system's idempotency key. Use one derived from the job, such as `baton-<job id>`, so every attempt of a job sends the same key.

The fencing token is what makes the first approach safe against zombies. Without it, a frozen worker that wakes up after its job was rescued would commit a second ledger row. The demo freezes workers precisely to show that it does not.

## Use it as a library

```go
pool, _ := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
_ = baton.Migrate(ctx, pool)

client := baton.NewClient(pool)
client.Enqueue(ctx, baton.EnqueueParams{
    Kind: "invoice.send", Args: Invoice{ID: 42},
    IdempotencyKey: "invoice-42", MaxAttempts: 8,
})
client.UpsertSchedule(ctx, baton.ScheduleParams{
    Name: "nightly-report", Spec: "0 3 * * *", Timezone: "Europe/London", Kind: "report.build",
})

worker, _ := baton.NewWorker(pool, map[string]baton.Handler{
    "invoice.send": func(ctx context.Context, job *baton.Job) error {
        var inv Invoice
        if err := json.Unmarshal(job.Args, &inv); err != nil {
            return baton.Permanent(err) // retrying will not help
        }
        return job.Complete(ctx, func(ctx context.Context, tx pgx.Tx) error {
            _, err := tx.Exec(ctx, `UPDATE invoices SET sent_at = now() WHERE id = $1`, inv.ID)
            return err
        })
    },
}, baton.WorkerConfig{Concurrency: 20, Coordinate: true})
worker.Run(ctx) // until ctx is cancelled, then drains
```

`EnqueueTx` enqueues inside your own transaction, so a job is created if and only if your change commits (the transactional outbox pattern).

## Run it without the demo

```bash
export DATABASE_URL=postgres://user:pass@localhost:5432/app
go run ./cmd/baton migrate
go run ./cmd/baton server &           # API, dashboard and metrics on :8080
go run ./cmd/baton worker --demo &    # --demo registers the demo handlers
go run ./cmd/baton enqueue --kind demo.flaky --args '{"fail_rate":0.5,"work_ms":300}'
```

Or with Docker Compose: PostgreSQL, a server and three workers.

```bash
docker compose up --build
docker compose kill -s KILL worker      # kill workers mid-job
docker compose pause worker             # or freeze them past their leases
```

## HTTP API

Requests that change state need `Authorization: Bearer $BATON_API_TOKEN` when the server has a token. Cross-site browser requests are refused either way.

| Method and path | Purpose |
| --- | --- |
| `POST /api/v1/jobs` | Enqueue `{kind, args, queue, priority, max_attempts, run_at or delay_seconds, timeout_seconds, idempotency_key}`. Returns 201, or 200 with the existing job when the idempotency key was already used for the same job, or 409 if it was used for a different one. |
| `GET /api/v1/jobs?state=&queue=&kind=&limit=&before=` | List jobs. State can also be `ready`, `waiting` or `retrying`. |
| `GET /api/v1/jobs/{id}` | A job and its full event history |
| `POST /api/v1/jobs/{id}/retry`, `/cancel`; `DELETE /api/v1/jobs/{id}` | Requeue (dead letters get a fresh attempt budget), cancel a job that has not started, delete a finished one |
| `GET /api/v1/schedules`; `PUT /api/v1/schedules/{name}`; `POST .../pause`, `.../resume`; `DELETE` | Recurring jobs |
| `GET /api/v1/nodes`, `/leader`, `/stats`, `/events?notable=true` | Cluster state |
| `GET /api/v1/ws` | WebSocket feed of dashboard snapshots |
| `GET /metrics` | Prometheus: jobs by state, age of the oldest ready job, nodes by state, leader term |
| `GET /healthz`, `/readyz` | Liveness, and readiness including the database |

## Configuration

Every command takes `--database-url` (default `$DATABASE_URL`), `--log-level` and `--log-format text|json`. Run `baton <command> -h` for the rest. The ones that matter most:

| Flag | Default | Meaning |
| --- | --- | --- |
| `worker --lease` | 30s | How long a job stays claimed without a heartbeat. Lower means faster rescue, but a longer database outage makes workers give up their jobs. |
| `worker --heartbeat` | lease ÷ 3 | Lease renewal and liveness interval. A node is lost after three missed beats. |
| `worker --concurrency` | 10 | Jobs run at once per worker |
| `worker --shutdown-timeout` | 30s | Drain time on SIGTERM before running jobs are released |
| `--coordinate` | true | Take part in leader election. Any number of nodes can. |
| `--leader-ttl` | 10s | Leader lease. Failover takes at most this long. |
| `server --token` | `$BATON_API_TOKEN` | Bearer token for changes |
| `server --chaos` | off | Kill and freeze endpoints for demos. Never enable this on a shared deployment. |

## Tests

```bash
go test -race ./...
```

The tests run against a real PostgreSQL: `$BATON_TEST_DATABASE_URL` if set, otherwise an embedded one. Each test gets its own database, cloned from a migrated template. They cover concurrent claiming (400 jobs, 6 workers, none run twice), a fenced-out stale completion, retries into the dead-letter queue, panics and timeouts, graceful release, leader failover with stale-term fencing, schedules firing once under concurrent leaders, idempotent and transactional enqueue, lost and returning nodes, the cron parser including DST, and the HTTP and WebSocket API. The chaos demo is the end-to-end test.

## Scope and limits

- **PostgreSQL is the coordination point.** This keeps the system small and makes transactional completion possible, but every claim, heartbeat and completion is a write. One PostgreSQL primary comfortably handles thousands of jobs a second, but not millions; at that scale you would partition queues or use a log-based system.
- **Execution is at-least-once** (see above). A handler with effects outside the database must make them idempotent.
- **A job runs in one worker at a time** only as long as clocks and leases behave as designed. Fencing makes a late *write* safe, but it cannot stop a zombie's side effects outside the database, which is why external calls need idempotency keys.
- **Not included:** workflows or job dependencies (Temporal's real strength), rate limiting per queue, unique-while-running constraints, and multi-tenant isolation.
- **The dashboard** shows the most recent 25 jobs per state and 60 events. Use the API to page through the rest.
