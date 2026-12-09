package baton

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Client enqueues and manages jobs and schedules.
type Client struct {
	pool *pgxpool.Pool
}

// NewClient returns a client that uses pool.
func NewClient(pool *pgxpool.Pool) *Client { return &Client{pool: pool} }

// Pool returns the client's connection pool.
func (c *Client) Pool() *pgxpool.Pool { return c.pool }

// EnqueueParams describes a job to add.
type EnqueueParams struct {
	Kind           string        // handler name, required
	Args           any           // marshalled to JSON; json.RawMessage is used as is
	Queue          string        // default "default"
	Priority       int           // higher runs first, -100 to 100
	MaxAttempts    int           // default 5
	RunAt          time.Time     // zero means now
	Timeout        time.Duration // zero means the worker's default
	IdempotencyKey string        // optional; repeating a key returns the existing job
}

var namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)

// ValidationError reports a bad request.
type ValidationError struct{ Msg string }

func (e *ValidationError) Error() string { return e.Msg }

func invalid(format string, args ...any) error {
	return &ValidationError{Msg: fmt.Sprintf(format, args...)}
}

func (p *EnqueueParams) normalize() (json.RawMessage, error) {
	if p.Queue == "" {
		p.Queue = "default"
	}
	if p.MaxAttempts == 0 {
		p.MaxAttempts = 5
	}
	switch {
	case !namePattern.MatchString(p.Kind):
		return nil, invalid("kind must be 1-128 letters, digits, '.', '_', ':' or '-'")
	case !namePattern.MatchString(p.Queue):
		return nil, invalid("queue must be 1-128 letters, digits, '.', '_', ':' or '-'")
	case p.Priority < -100 || p.Priority > 100:
		return nil, invalid("priority must be between -100 and 100")
	case p.MaxAttempts < 1 || p.MaxAttempts > 100:
		return nil, invalid("max_attempts must be between 1 and 100")
	case p.Timeout != 0 && (p.Timeout < time.Second || p.Timeout > 24*time.Hour):
		return nil, invalid("timeout must be between 1 second and 24 hours")
	case len(p.IdempotencyKey) > 256:
		return nil, invalid("idempotency_key must be at most 256 characters")
	}
	args, err := marshalArgs(p.Args)
	if err != nil {
		return nil, err
	}
	if len(args) > 256<<10 {
		return nil, invalid("args must be at most 256 KiB of JSON")
	}
	return args, nil
}

func marshalArgs(v any) (json.RawMessage, error) {
	switch a := v.(type) {
	case nil:
		return json.RawMessage(`{}`), nil
	case json.RawMessage:
		if len(a) == 0 {
			return json.RawMessage(`{}`), nil
		}
		if !json.Valid(a) {
			return nil, invalid("args must be valid JSON")
		}
		return a, nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, invalid("args: %v", err)
		}
		return b, nil
	}
}

func nullIfZero[T comparable](v T) *T {
	var zero T
	if v == zero {
		return nil
	}
	return &v
}

// Enqueue adds a job. With an idempotency key that is already in use it
// returns the existing job and created=false, or ErrConflict if that job has a
// different kind, queue or arguments.
func (c *Client) Enqueue(ctx context.Context, p EnqueueParams) (job *Job, created bool, err error) {
	return enqueue(ctx, c.pool, p)
}

// EnqueueTx adds a job inside the caller's transaction, so it exists only if
// the transaction commits: the transactional outbox pattern.
func (c *Client) EnqueueTx(ctx context.Context, tx pgx.Tx, p EnqueueParams) (job *Job, created bool, err error) {
	return enqueue(ctx, tx, p)
}

func enqueue(ctx context.Context, db DB, p EnqueueParams) (*Job, bool, error) {
	args, err := p.normalize()
	if err != nil {
		return nil, false, err
	}
	var timeout *int
	if p.Timeout > 0 {
		s := int(p.Timeout.Round(time.Second) / time.Second)
		timeout = &s
	}
	var runAt *time.Time
	if !p.RunAt.IsZero() {
		runAt = &p.RunAt
	}

	row := db.QueryRow(ctx, `
		WITH inserted AS (
			INSERT INTO baton_jobs (queue, kind, args, priority, max_attempts, timeout_seconds, run_at, state, idempotency_key)
			VALUES ($1, $2, $3, $4, $5, $6, coalesce($7, now()),
			        CASE WHEN coalesce($7, now()) > now() THEN 'scheduled' ELSE 'available' END, $8)
			ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
			RETURNING *
		), event AS (
			INSERT INTO baton_events (kind, job_id, message)
			SELECT 'enqueued', id, CASE WHEN state = 'scheduled'
				THEN 'scheduled for ' || to_char(run_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS "UTC"')
				ELSE 'enqueued on ' || queue END
			FROM inserted
		)
		SELECT `+jobColumns+` FROM inserted`,
		p.Queue, p.Kind, args, p.Priority, p.MaxAttempts, timeout, runAt, nullIfZero(p.IdempotencyKey))
	job, err := scanJob(row)
	if err == nil {
		return job, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, err
	}

	// The idempotency key is taken: return that job if it is the same request.
	existing, err := scanJob(db.QueryRow(ctx, `SELECT `+jobColumns+` FROM baton_jobs WHERE idempotency_key = $1`, p.IdempotencyKey))
	if err != nil {
		return nil, false, err
	}
	if existing.Kind != p.Kind || existing.Queue != p.Queue || !sameJSON(existing.Args, args) {
		return existing, false, fmt.Errorf("%w: idempotency key %q belongs to job %d with different data", ErrConflict, p.IdempotencyKey, existing.ID)
	}
	return existing, false, nil
}

func sameJSON(a, b []byte) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return bytes.Equal(a, b)
	}
	ja, _ := json.Marshal(x)
	jb, _ := json.Marshal(y)
	return bytes.Equal(ja, jb)
}

// Job returns one job.
func (c *Client) Job(ctx context.Context, id int64) (*Job, error) {
	job, err := scanJob(c.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM baton_jobs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return job, err
}

// JobEvents returns a job's audit trail, oldest first.
func (c *Client) JobEvents(ctx context.Context, id int64) ([]Event, error) {
	rows, err := c.pool.Query(ctx, `SELECT `+eventColumns+` FROM baton_events WHERE job_id = $1 ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	return collectEvents(rows)
}

// ListParams filters Jobs. State also accepts three views: "ready" (due now),
// "waiting" (scheduled for later) and "retrying" (in backoff).
type ListParams struct {
	State    string
	Queue    string
	Kind     string
	Limit    int   // default 50, at most 500
	BeforeID int64 // for paging: only jobs with a smaller ID
}

// Jobs lists jobs, newest first except for the ready and running views,
// which use the order workers see.
func (c *Client) Jobs(ctx context.Context, p ListParams) ([]*Job, error) {
	if p.Limit <= 0 {
		p.Limit = 50
	}
	p.Limit = min(p.Limit, 500)

	where, order, state := "true", "id DESC", ""
	switch p.State {
	case "":
	case "ready":
		where, order = "state IN ('scheduled', 'available', 'retryable') AND run_at <= now()", "priority DESC, run_at, id"
	case "waiting":
		where, order = "state = 'scheduled' AND run_at > now()", "run_at, id"
	case "retrying":
		where, order = "state = 'retryable' AND run_at > now()", "run_at, id"
	case string(StateRunning):
		where, order = "state = 'running'", "attempted_at, id"
	case string(StateScheduled), string(StateAvailable), string(StateRetryable):
		state = p.State
	case string(StateSucceeded), string(StateDead), string(StateCancelled):
		state, order = p.State, "finished_at DESC NULLS LAST, id DESC"
	default:
		return nil, invalid("unknown state %q", p.State)
	}
	rows, err := c.pool.Query(ctx, `SELECT `+jobColumns+` FROM baton_jobs
		WHERE `+where+`
		  AND ($1 = '' OR queue = $1) AND ($2 = '' OR kind = $2) AND ($3 = 0 OR id < $3) AND ($4 = '' OR state = $4)
		ORDER BY `+order+` LIMIT $5`, p.Queue, p.Kind, p.BeforeID, state, p.Limit)
	if err != nil {
		return nil, err
	}
	return collectJobs(rows)
}

// Retry makes a job run as soon as possible. A dead or cancelled job starts
// again with a fresh attempt budget; a waiting or retrying job skips the rest
// of its wait. Running and succeeded jobs cannot be retried.
func (c *Client) Retry(ctx context.Context, id int64) (*Job, error) {
	return c.transition(ctx, id, `
		UPDATE baton_jobs SET state = 'available', run_at = now(), updated_at = now(), finished_at = NULL,
			attempt = CASE WHEN state IN ('dead', 'cancelled') THEN 0 ELSE attempt END
		WHERE id = $1 AND state IN ('dead', 'cancelled', 'retryable', 'scheduled', 'available')
		RETURNING `+jobColumns, "retried", "requeued by an operator")
}

// Cancel stops a job that has not started. Running jobs cannot be cancelled.
func (c *Client) Cancel(ctx context.Context, id int64) (*Job, error) {
	return c.transition(ctx, id, `
		UPDATE baton_jobs SET state = 'cancelled', finished_at = now(), updated_at = now()
		WHERE id = $1 AND state IN ('scheduled', 'available', 'retryable')
		RETURNING `+jobColumns, "cancelled", "cancelled by an operator")
}

func (c *Client) transition(ctx context.Context, id int64, sql, event, message string) (*Job, error) {
	var job *Job
	err := pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		var err error
		job, err = scanJob(tx.QueryRow(ctx, sql, id))
		if errors.Is(err, pgx.ErrNoRows) {
			var state State
			if err := tx.QueryRow(ctx, `SELECT state FROM baton_jobs WHERE id = $1`, id).Scan(&state); errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			} else if err != nil {
				return err
			}
			return fmt.Errorf("%w: job %d is %s", ErrConflict, id, state)
		}
		if err != nil {
			return err
		}
		if err := insertEvent(ctx, tx, event, id, "", 0, 0, message); err != nil {
			return err
		}
		if job.State == StateAvailable {
			_, err = tx.Exec(ctx, `SELECT pg_notify('baton_jobs', '')`)
		}
		return err
	})
	return job, err
}

// Delete removes a finished job and its events.
func (c *Client) Delete(ctx context.Context, id int64) error {
	tag, err := c.pool.Exec(ctx, `DELETE FROM baton_jobs WHERE id = $1 AND state IN ('succeeded', 'dead', 'cancelled')`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		if _, err := c.Job(ctx, id); err != nil {
			return err
		}
		return fmt.Errorf("%w: only finished jobs can be deleted", ErrConflict)
	}
	return nil
}

// Stats counts jobs by state. Ready, Waiting and Retrying split the
// not-yet-running states by whether they are due.
type Stats struct {
	Ready     int64 `json:"ready"`
	Waiting   int64 `json:"waiting"`
	Retrying  int64 `json:"retrying"`
	Running   int64 `json:"running"`
	Succeeded int64 `json:"succeeded"`
	Dead      int64 `json:"dead"`
	Cancelled int64 `json:"cancelled"`
}

// Stats returns job counts.
func (c *Client) Stats(ctx context.Context) (Stats, error) {
	var s Stats
	err := c.pool.QueryRow(ctx, `SELECT
		count(*) FILTER (WHERE state IN ('scheduled', 'available', 'retryable') AND run_at <= now()),
		count(*) FILTER (WHERE state = 'scheduled' AND run_at > now()),
		count(*) FILTER (WHERE state = 'retryable' AND run_at > now()),
		count(*) FILTER (WHERE state = 'running'),
		count(*) FILTER (WHERE state = 'succeeded'),
		count(*) FILTER (WHERE state = 'dead'),
		count(*) FILTER (WHERE state = 'cancelled')
		FROM baton_jobs`).Scan(&s.Ready, &s.Waiting, &s.Retrying, &s.Running, &s.Succeeded, &s.Dead, &s.Cancelled)
	return s, err
}

// Nodes lists registered processes, live ones first.
func (c *Client) Nodes(ctx context.Context) ([]Node, error) {
	rows, err := c.pool.Query(ctx, `SELECT `+nodeColumns+` FROM baton_nodes
		ORDER BY state IN ('stopped', 'lost'), kind DESC, started_at`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Node, error) { return scanNode(row) })
}

// Leader returns the current leader lease, or ErrNotFound before the first
// election.
func (c *Client) Leader(ctx context.Context) (*Leader, error) {
	var l Leader
	err := c.pool.QueryRow(ctx, `SELECT holder, term, acquired_at, renewed_at, expires_at, expires_at > now()
		FROM baton_leader WHERE id = 1`).Scan(&l.NodeID, &l.Term, &l.AcquiredAt, &l.RenewedAt, &l.ExpiresAt, &l.Valid)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return &l, err
}

// EventQuery selects events for Client.Events.
type EventQuery struct {
	Limit    int   // default 100, at most 500
	BeforeID int64 // only events older than this one, for paging
	Notable  bool  // leave out the events every healthy job records: enqueued, claimed, succeeded
}

var routineEvents = []string{"enqueued", "claimed", "succeeded"}

// Events returns the latest events, newest first.
func (c *Client) Events(ctx context.Context, q EventQuery) ([]Event, error) {
	if q.Limit <= 0 || q.Limit > 500 {
		q.Limit = 100
	}
	rows, err := c.pool.Query(ctx, `SELECT `+eventColumns+` FROM baton_events
		WHERE ($1 = 0 OR id < $1) AND (NOT $2 OR kind <> ALL ($3))
		ORDER BY id DESC LIMIT $4`, q.BeforeID, q.Notable, routineEvents, q.Limit)
	if err != nil {
		return nil, err
	}
	return collectEvents(rows)
}
