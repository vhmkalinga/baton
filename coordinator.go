package baton

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// CoordinatorConfig configures leader election and the leader's duties.
type CoordinatorConfig struct {
	LeaderTTL time.Duration // how long a leader lease lasts without renewal, default 10s
	Interval  time.Duration // how often to campaign or renew and run duties, default 1s
	Backoff   Backoff       // wait before retrying a job whose worker died, default DefaultBackoff
	Retention time.Duration // how long finished jobs and cluster events are kept, default 24h
}

// Coordinator takes part in leader election. While it holds the leader lease
// it runs the cluster's housekeeping: rescuing jobs whose lease expired,
// enqueuing recurring schedules, marking silent nodes as lost and pruning old
// rows. Every duty runs in a transaction that first re-checks the lease, so a
// leader that was paused and replaced cannot act on a stale term.
type Coordinator struct {
	pool   *pgxpool.Pool
	nodeID string
	cfg    CoordinatorConfig
	log    *slog.Logger
	gate   *pauseGate

	mu        sync.Mutex
	leader    bool
	term      int64
	lastRenew time.Time
	lastPrune time.Time
}

var errNotLeader = errors.New("baton: not the leader")

// NewCoordinator returns a coordinator that campaigns as nodeID.
func NewCoordinator(pool *pgxpool.Pool, nodeID string, cfg CoordinatorConfig, log *slog.Logger) *Coordinator {
	if cfg.LeaderTTL <= 0 {
		cfg.LeaderTTL = 10 * time.Second
	}
	if cfg.Interval <= 0 {
		cfg.Interval = time.Second
	}
	if cfg.Backoff.Base <= 0 {
		cfg.Backoff = DefaultBackoff
	}
	if cfg.Retention <= 0 {
		cfg.Retention = 24 * time.Hour
	}
	if log == nil {
		log = slog.Default()
	}
	return &Coordinator{pool: pool, nodeID: nodeID, cfg: cfg, log: log}
}

// IsLeader reports whether this coordinator believes it holds the lease, and
// for which term.
func (c *Coordinator) IsLeader() (bool, int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leader, c.term
}

// Run campaigns and runs duties every Interval until ctx is cancelled, then
// gives up the lease so another node can take over at once.
func (c *Coordinator) Run(ctx context.Context) {
	t := time.NewTicker(c.cfg.Interval)
	defer t.Stop()
	for {
		if !c.gate.paused() {
			c.tick(ctx)
		}
		select {
		case <-ctx.Done():
			c.resign()
			return
		case <-t.C:
		}
	}
}

func (c *Coordinator) tick(ctx context.Context) {
	term, ok, err := c.campaign(ctx)
	switch {
	case err != nil:
		if ctx.Err() != nil {
			return
		}
		c.log.Warn("leader election failed", "err", err)
		if leader, _ := c.IsLeader(); leader && time.Since(c.lastRenew) > c.cfg.LeaderTTL {
			c.stepDown("could not renew the leader lease in time")
		}
		return
	case !ok:
		if leader, _ := c.IsLeader(); leader {
			c.stepDown("another node holds the leader lease")
		}
		return
	}

	c.mu.Lock()
	fresh := !c.leader || c.term != term
	c.leader, c.term, c.lastRenew = true, term, time.Now()
	c.mu.Unlock()
	if fresh {
		c.log.Info("became leader", "term", term)
	}

	if err := c.duties(ctx, term); errors.Is(err, errNotLeader) {
		c.stepDown("lease no longer valid")
	} else if err != nil && ctx.Err() == nil {
		c.log.Error("leader duty failed", "err", err)
	}
}

func (c *Coordinator) stepDown(reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader {
		c.log.Warn("no longer leader", "term", c.term, "reason", reason)
	}
	c.leader, c.term = false, 0
}

// campaign renews the lease if this node holds it, or takes it if it has
// expired. A new holder, or the same holder after a lapse, gets a new term.
func (c *Coordinator) campaign(ctx context.Context) (term int64, ok bool, err error) {
	err = pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		var holder string
		var current int64
		var expired bool
		err := tx.QueryRow(ctx, `SELECT holder, term, expires_at <= now() FROM baton_leader WHERE id = 1`).Scan(&holder, &current, &expired)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err == nil && holder != c.nodeID && !expired {
			return nil // someone else leads; do not take the row lock
		}

		var fresh bool
		err = tx.QueryRow(ctx, `
			INSERT INTO baton_leader AS l (id, holder, term, acquired_at, renewed_at, expires_at)
			VALUES (1, $1, 1, now(), now(), now() + make_interval(secs => $2))
			ON CONFLICT (id) DO UPDATE SET
				holder = EXCLUDED.holder,
				term = CASE WHEN l.holder = EXCLUDED.holder AND l.expires_at > now() THEN l.term ELSE l.term + 1 END,
				acquired_at = CASE WHEN l.holder = EXCLUDED.holder AND l.expires_at > now() THEN l.acquired_at ELSE now() END,
				renewed_at = now(),
				expires_at = EXCLUDED.expires_at
			WHERE l.holder = EXCLUDED.holder OR l.expires_at <= now()
			RETURNING term, acquired_at = now()`, c.nodeID, c.cfg.LeaderTTL.Seconds()).Scan(&term, &fresh)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		ok = true
		if !fresh {
			return nil
		}
		msg := fmt.Sprintf("%s elected leader for term %d", c.nodeID, term)
		if holder != "" && holder != c.nodeID {
			msg += fmt.Sprintf(", taking over from %s", holder)
		}
		return insertEvent(ctx, tx, "leader_elected", 0, c.nodeID, 0, 0, msg)
	})
	return term, ok, err
}

func (c *Coordinator) resign() {
	leader, term := c.IsLeader()
	if !leader {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE baton_leader SET expires_at = now() WHERE id = 1 AND holder = $1 AND term = $2`, c.nodeID, term)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		return insertEvent(ctx, tx, "leader_resigned", 0, c.nodeID, 0, 0, fmt.Sprintf("%s stepped down from term %d", c.nodeID, term))
	})
	if err != nil {
		c.log.Warn("could not resign leadership; the lease will expire instead", "err", err)
	}
	c.stepDown("shutting down")
}

// fenced runs fn in a transaction that holds a share lock on the leader row
// while this node's term is current. A takeover needs a conflicting lock, so
// it waits for fn to commit; after a takeover the check fails.
func (c *Coordinator) fenced(ctx context.Context, term int64, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		var one int
		err := tx.QueryRow(ctx, `SELECT 1 FROM baton_leader
			WHERE id = 1 AND holder = $1 AND term = $2 AND expires_at > now() FOR SHARE`, c.nodeID, term).Scan(&one)
		if errors.Is(err, pgx.ErrNoRows) {
			return errNotLeader
		}
		if err != nil {
			return err
		}
		return fn(tx)
	})
}

func (c *Coordinator) duties(ctx context.Context, term int64) error {
	var rescued, fired, lost int
	steps := []func(pgx.Tx) error{
		func(tx pgx.Tx) (err error) { rescued, err = rescueExpired(ctx, tx, c.cfg.Backoff); return },
		func(tx pgx.Tx) (err error) { fired, err = fireSchedules(ctx, tx); return },
		func(tx pgx.Tx) (err error) { lost, err = markLostNodes(ctx, tx); return },
	}
	if time.Since(c.lastPrune) > 30*time.Second {
		steps = append(steps, func(tx pgx.Tx) error { return prune(ctx, tx, c.cfg.Retention) })
		c.lastPrune = time.Now()
	}
	for _, step := range steps {
		if err := c.fenced(ctx, term, step); err != nil {
			return err
		}
	}
	if rescued > 0 {
		c.log.Info("rescued jobs whose lease expired", "jobs", rescued)
	}
	if fired > 0 {
		c.log.Debug("enqueued scheduled jobs", "jobs", fired)
	}
	if lost > 0 {
		c.log.Warn("marked silent nodes as lost", "nodes", lost)
	}
	return nil
}

// rescueExpired takes back jobs whose worker stopped renewing its lease. The
// fencing token is cleared, so the old worker can no longer write an outcome,
// and the job is retried after a backoff or, with no attempts left, moved to
// the dead-letter queue. A worker that crashes on every attempt of a job
// therefore cannot keep it in a loop forever.
func rescueExpired(ctx context.Context, tx pgx.Tx, backoff Backoff) (int, error) {
	rows, err := tx.Query(ctx, `SELECT id, attempt, max_attempts, fence, coalesce(worker_id, '') FROM baton_jobs
		WHERE state = 'running' AND lease_expires_at < now()
		ORDER BY lease_expires_at LIMIT 500 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return 0, err
	}
	type expired struct {
		id, fence      int64
		attempt, limit int
		worker         string
	}
	jobs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (expired, error) {
		var e expired
		err := row.Scan(&e.id, &e.attempt, &e.limit, &e.fence, &e.worker)
		return e, err
	})
	if err != nil || len(jobs) == 0 {
		return 0, err
	}

	ids := make([]int64, len(jobs))
	fences := make([]int64, len(jobs))
	attempts := make([]int32, len(jobs))
	workers := make([]string, len(jobs))
	states := make([]string, len(jobs))
	delays := make([]float64, len(jobs))
	messages := make([]string, len(jobs))
	for i, j := range jobs {
		ids[i], fences[i], attempts[i], workers[i] = j.id, j.fence, int32(j.attempt), j.worker
		if j.attempt >= j.limit {
			states[i] = string(StateDead)
			messages[i] = fmt.Sprintf("lease expired: %s stopped heartbeating during attempt %d of %d; no attempts left, moved to dead letters",
				j.worker, j.attempt, j.limit)
		} else {
			d := backoff.Delay(j.attempt)
			states[i], delays[i] = string(StateRetryable), d.Seconds()
			messages[i] = fmt.Sprintf("lease expired: %s stopped heartbeating during attempt %d of %d; fence %d revoked, retry in %s",
				j.worker, j.attempt, j.limit, j.fence, d.Round(time.Millisecond))
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE baton_jobs j SET
			state = u.state,
			run_at = CASE WHEN u.state = 'retryable' THEN now() + make_interval(secs => u.delay) ELSE j.run_at END,
			finished_at = CASE WHEN u.state = 'dead' THEN now() END,
			fence = NULL, lease_expires_at = NULL, last_error = u.message, updated_at = now()
		FROM unnest($1::bigint[], $2::text[], $3::float8[], $4::text[]) AS u(id, state, delay, message)
		WHERE j.id = u.id`, ids, states, delays, messages); err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO baton_events (kind, job_id, node_id, attempt, fence, message)
		SELECT 'lease_expired', u.id, NULLIF(u.node, ''), u.attempt, u.fence, u.message
		FROM unnest($1::bigint[], $2::text[], $3::int[], $4::bigint[], $5::text[]) AS u(id, node, attempt, fence, message)`,
		ids, workers, attempts, fences, messages)
	return len(jobs), err
}

// markLostNodes flags nodes that missed three heartbeats in a row.
func markLostNodes(ctx context.Context, tx pgx.Tx) (int, error) {
	tag, err := tx.Exec(ctx, `
		WITH lost AS (
			UPDATE baton_nodes SET state = 'lost'
			WHERE state IN ('active', 'draining') AND heartbeat_at < now() - make_interval(secs => 3 * heartbeat_ms / 1000.0)
			RETURNING id, kind, heartbeat_at
		)
		INSERT INTO baton_events (kind, node_id, message)
		SELECT 'node_lost', id, kind || ' ' || id || ' missed 3 heartbeats; last seen '
		       || round(extract(epoch FROM now() - heartbeat_at)::numeric, 1) || 's ago'
		FROM lost`)
	return int(tag.RowsAffected()), err
}

// prune deletes finished jobs and cluster events past the retention period.
// Dead-lettered jobs are kept until someone retries or deletes them.
func prune(ctx context.Context, tx pgx.Tx, retention time.Duration) error {
	secs := retention.Seconds()
	if _, err := tx.Exec(ctx, `DELETE FROM baton_jobs WHERE id IN (
		SELECT id FROM baton_jobs WHERE state IN ('succeeded', 'cancelled')
		AND finished_at < now() - make_interval(secs => $1) LIMIT 5000)`, secs); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM baton_events WHERE id IN (
		SELECT id FROM baton_events WHERE job_id IS NULL AND at < now() - make_interval(secs => $1) LIMIT 5000)`, secs); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DELETE FROM baton_nodes WHERE state IN ('stopped', 'lost')
		AND heartbeat_at < now() - make_interval(secs => least($1, 3600))`, secs)
	return err
}
