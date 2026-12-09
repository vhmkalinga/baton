# Design notes

## Decisions

| Decision | Why | Cost |
| --- | --- | --- |
| PostgreSQL rather than etcd | The job's state change and the handler's own writes can share a transaction. That is what turns at-least-once execution into exactly-once effects, and etcd cannot offer it. PostgreSQL also gives indexes for listing and filtering jobs, and most teams already run it. | Throughput is bounded by one primary's write rate. |
| `FOR UPDATE SKIP LOCKED` claims | Competing workers skip rows another transaction has locked instead of queueing behind them, so claiming scales with workers without double claims. The claim, the state change and the audit event are one statement. | Strict FIFO only within a priority, and only approximately under contention. |
| Leases with fencing tokens, not row locks held for the whole job | Holding a transaction open for a 5-minute job ties up a connection and turns a frozen worker into a frozen lock. A lease plus a token from a sequence that never repeats lets a job be safely taken away from a worker that went silent. | A heartbeat write per worker per interval. |
| Leases measured on the database clock | Workers compare nothing against their own clocks, so clock skew between machines does not shorten or lengthen leases. | None worth noting. |
| Rescue done by the leader, not by whoever notices | One process does it per interval, which keeps the contention and the event log clean. Correctness does not depend on it: a rescue is a conditional update, so two leaders rescuing at once is harmless. | Rescue waits for a leader; after a leader dies, up to one leader TTL. |
| Leader term checked inside each duty's transaction | A leader that was paused and lost its lease cannot fire schedules or rescue jobs under its old term, because the transaction re-reads the term with `FOR SHARE`. | One extra row read per duty. |
| Schedules enqueue with an idempotency key per tick | Firing a tick twice, from overlapping leaders or a retried transaction, creates the job once. Missed ticks while no leader ran collapse into one run instead of a burst. | A run missed during an outage longer than one period happens once, not once per missed tick. |
| `LISTEN/NOTIFY` with polling as the fallback | Jobs start within milliseconds of being enqueued without hammering the database. Notifications are lost while a listener reconnects, so workers also poll. | A dedicated connection per worker for listening. |
| Statement-level notify triggers | A bulk insert of 10,000 jobs sends one notification, not 10,000. | None. |
| Self-fencing workers | If a worker cannot heartbeat for a whole lease, the leader has probably rescued its jobs. The worker cancels them rather than keep working on jobs it no longer owns. | During a database outage longer than a lease, in-flight work is abandoned and redone. |
| A cron parser written for this | The scheduling rules (day-of-month OR day-of-week like Vixie cron, time zones, DST gaps and repeats) are part of what the project demonstrates, and the parser is small. | Less coverage of exotic syntax than a mature library. |
| One snapshot per dashboard push | Each WebSocket message is the complete state, so a slow or reconnecting client only ever needs the newest one. Updates are coalesced to five a second at most. | Larger messages than diffs; fine for an operations dashboard. |

## Failure scenarios

What happens to a job, and who notices, in each failure. The demo exercises the first four.

| Failure | Detected by | Outcome |
| --- | --- | --- |
| Worker killed mid-job | Its leases stop being renewed; the leader sees them expire | The job returns to the queue with backoff, counts the attempt, and runs elsewhere. If the dead worker had committed, its completion is already durable and nothing is rerun. |
| Worker frozen past its lease (GC pause, SIGSTOP, VM migration) | Same as a kill | The job runs elsewhere. When the frozen worker wakes, its completion fails the fence check and is recorded as `fence_rejected`. Its handler's in-transaction writes roll back with it. |
| Worker loses the database, but keeps running | Its own heartbeat loop | After a lease without a successful heartbeat it cancels its jobs. Any commit it attempts later is fenced out. |
| Leader killed or frozen | Other candidates see the leader lease expire | A candidate takes over with term + 1. The old leader's duty transactions fail the term check if it wakes. |
| Worker crashes after the effect committed but before acknowledging | Nothing to detect | Not possible with `Complete`: the effect and the state change are one commit. For effects outside the database, the handler runs again and must use an idempotency key. |
| Handler panics | The worker's recover | Recorded as a failed attempt, with the panic and stack, then retried. |
| Handler hangs | The job's timeout | Context cancelled with a timeout cause and recorded as a failed attempt. A handler that ignores its context keeps a slot busy, but cannot commit after its lease is gone. |
| Database restarts | Every node's next query | Completions and failures are retried on transient errors; claims, heartbeats and leader duties simply try again on their next tick. If the outage outlasts a lease, workers self-fence and the jobs are rescued afterwards. |
| Network partition between a worker and the database | Both sides | As a frozen worker: the job moves, the isolated worker's writes cannot land. |
| Deploy (SIGTERM) | The worker | It stops claiming, finishes jobs for up to the shutdown timeout, then releases the rest without spending an attempt. |
| Poison message | Attempt count | After `max_attempts` the job is dead-lettered with its last error. It can be retried from the API or the dashboard once the cause is fixed. |
| Process paused while holding a transaction | `idle_in_transaction_session_timeout` (30s, set by the CLI) | PostgreSQL ends the session and its locks are released. |

## Things deliberately left out

- **Workflows.** Temporal's model (durable, replayed workflow code with activities) is a different and much bigger system. Baton is the activity layer.
- **Per-job heartbeat payloads and progress.** Easy to add on the existing heartbeat statement, but not needed to show the guarantees.
- **Sharding queues across databases.** The schema has no cross-job constraints that would prevent it, but the client does not route.
