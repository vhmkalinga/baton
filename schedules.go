package baton

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/vhmkalinga/baton/internal/cron"
)

// Schedule enqueues a job every time its spec fires.
type Schedule struct {
	ID             int64           `json:"id"`
	Name           string          `json:"name"`
	Spec           string          `json:"spec"`
	Timezone       string          `json:"timezone"`
	Queue          string          `json:"queue"`
	Kind           string          `json:"kind"`
	Args           json.RawMessage `json:"args"`
	Priority       int             `json:"priority"`
	MaxAttempts    int             `json:"max_attempts"`
	TimeoutSeconds *int            `json:"timeout_seconds,omitempty"`
	Enabled        bool            `json:"enabled"`
	NextRunAt      time.Time       `json:"next_run_at"`
	LastRunAt      *time.Time      `json:"last_run_at,omitempty"`
	LastJobID      *int64          `json:"last_job_id,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

// ScheduleParams describes a recurring job. Spec is a five-field cron
// expression, a macro such as @hourly, or "@every 30s".
type ScheduleParams struct {
	Name        string
	Spec        string
	Timezone    string // IANA name, default UTC
	Kind        string
	Args        any
	Queue       string
	Priority    int
	MaxAttempts int
	Timeout     time.Duration
	Paused      bool
}

const scheduleColumns = `id, name, spec, timezone, queue, kind, args, priority, max_attempts, timeout_seconds,
	enabled, next_run_at, last_run_at, last_job_id, created_at, updated_at`

func scanSchedule(row pgx.Row) (*Schedule, error) {
	var s Schedule
	var args []byte
	err := row.Scan(&s.ID, &s.Name, &s.Spec, &s.Timezone, &s.Queue, &s.Kind, &args, &s.Priority, &s.MaxAttempts,
		&s.TimeoutSeconds, &s.Enabled, &s.NextRunAt, &s.LastRunAt, &s.LastJobID, &s.CreatedAt, &s.UpdatedAt)
	s.Args = args
	return &s, err
}

func parseSchedule(spec, timezone string) (cron.Schedule, *time.Location, error) {
	sched, err := cron.Parse(spec)
	if err != nil {
		return nil, nil, &ValidationError{Msg: err.Error()}
	}
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		return nil, nil, invalid("unknown timezone %q", timezone)
	}
	return sched, loc, nil
}

// nextRun returns the first fire time after now, or an error for specs that
// never fire, such as February 30th.
func nextRun(sched cron.Schedule, loc *time.Location, now time.Time) (time.Time, error) {
	next := sched.Next(now.In(loc))
	if next.IsZero() {
		return next, invalid("schedule never fires")
	}
	return next, nil
}

// UpsertSchedule creates or replaces a schedule by name. Changing the spec or
// timezone, or resuming it, recomputes the next run from now.
func (c *Client) UpsertSchedule(ctx context.Context, p ScheduleParams) (*Schedule, error) {
	if p.Timezone == "" {
		p.Timezone = "UTC"
	}
	if !namePattern.MatchString(p.Name) {
		return nil, invalid("schedule name must be 1-128 letters, digits, '.', '_', ':' or '-'")
	}
	ep := EnqueueParams{Kind: p.Kind, Args: p.Args, Queue: p.Queue, Priority: p.Priority, MaxAttempts: p.MaxAttempts, Timeout: p.Timeout}
	args, err := ep.normalize()
	if err != nil {
		return nil, err
	}
	sched, loc, err := parseSchedule(p.Spec, p.Timezone)
	if err != nil {
		return nil, err
	}
	var now time.Time
	if err := c.pool.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return nil, err
	}
	next, err := nextRun(sched, loc, now)
	if err != nil {
		return nil, err
	}
	var timeout *int
	if ep.Timeout > 0 {
		s := int(ep.Timeout / time.Second)
		timeout = &s
	}

	return scanSchedule(c.pool.QueryRow(ctx, `
		INSERT INTO baton_schedules AS s (name, spec, timezone, queue, kind, args, priority, max_attempts, timeout_seconds, enabled, next_run_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (name) DO UPDATE SET
			spec = EXCLUDED.spec, timezone = EXCLUDED.timezone, queue = EXCLUDED.queue, kind = EXCLUDED.kind,
			args = EXCLUDED.args, priority = EXCLUDED.priority, max_attempts = EXCLUDED.max_attempts,
			timeout_seconds = EXCLUDED.timeout_seconds, enabled = EXCLUDED.enabled,
			next_run_at = CASE WHEN s.spec = EXCLUDED.spec AND s.timezone = EXCLUDED.timezone AND s.enabled
			                   THEN s.next_run_at ELSE EXCLUDED.next_run_at END,
			updated_at = now()
		RETURNING `+scheduleColumns,
		p.Name, p.Spec, p.Timezone, ep.Queue, ep.Kind, args, ep.Priority, ep.MaxAttempts, timeout, !p.Paused, next))
}

// Schedules lists all schedules by name.
func (c *Client) Schedules(ctx context.Context) ([]*Schedule, error) {
	rows, err := c.pool.Query(ctx, `SELECT `+scheduleColumns+` FROM baton_schedules ORDER BY name`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Schedule, error) { return scanSchedule(row) })
}

// SetScheduleEnabled pauses or resumes a schedule. Resuming starts counting
// from now, so the paused period does not fire.
func (c *Client) SetScheduleEnabled(ctx context.Context, name string, enabled bool) (*Schedule, error) {
	var out *Schedule
	err := pgx.BeginFunc(ctx, c.pool, func(tx pgx.Tx) error {
		var spec, tz string
		var now time.Time
		err := tx.QueryRow(ctx, `SELECT spec, timezone, now() FROM baton_schedules WHERE name = $1 FOR UPDATE`, name).Scan(&spec, &tz, &now)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		} else if err != nil {
			return err
		}
		sched, loc, err := parseSchedule(spec, tz)
		if err != nil {
			return err
		}
		next, err := nextRun(sched, loc, now)
		if err != nil {
			return err
		}
		out, err = scanSchedule(tx.QueryRow(ctx, `UPDATE baton_schedules
			SET enabled = $2, next_run_at = CASE WHEN $2 AND NOT enabled THEN $3 ELSE next_run_at END, updated_at = now()
			WHERE name = $1 RETURNING `+scheduleColumns, name, enabled, next))
		return err
	})
	return out, err
}

// DeleteSchedule removes a schedule. Jobs it already enqueued are kept.
func (c *Client) DeleteSchedule(ctx context.Context, name string) error {
	tag, err := c.pool.Exec(ctx, `DELETE FROM baton_schedules WHERE name = $1`, name)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// fireSchedules enqueues one job for every due schedule and moves each
// schedule to its next fire time. Missed fire times collapse into one run.
// The idempotency key makes a fire time produce at most one job even if two
// nodes ran this at once.
func fireSchedules(ctx context.Context, tx pgx.Tx) (int, error) {
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return 0, err
	}
	rows, err := tx.Query(ctx, `SELECT `+scheduleColumns+` FROM baton_schedules
		WHERE enabled AND next_run_at <= now() ORDER BY next_run_at LIMIT 100 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return 0, err
	}
	due, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Schedule, error) { return scanSchedule(row) })
	if err != nil {
		return 0, err
	}

	fired := 0
	for _, s := range due {
		sched, loc, err := parseSchedule(s.Spec, s.Timezone)
		if err != nil {
			if _, err := tx.Exec(ctx, `UPDATE baton_schedules SET enabled = false, updated_at = now() WHERE id = $1`, s.ID); err != nil {
				return fired, err
			}
			continue
		}
		next := sched.Next(s.NextRunAt.In(loc))
		if !next.IsZero() && !next.After(now) {
			next = sched.Next(now.In(loc)) // skip the fire times we missed
		}
		enabled := !next.IsZero()
		if !enabled {
			next = s.NextRunAt
		}

		key := fmt.Sprintf("schedule:%d:%d", s.ID, s.NextRunAt.Unix())
		var jobID *int64
		err = tx.QueryRow(ctx, `
			INSERT INTO baton_jobs (queue, kind, args, priority, max_attempts, timeout_seconds, run_at, state, idempotency_key, schedule_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, 'available', $8, $9)
			ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
			RETURNING id`, s.Queue, s.Kind, s.Args, s.Priority, s.MaxAttempts, s.TimeoutSeconds, s.NextRunAt, key, s.ID).Scan(&jobID)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fired, err
		}
		if jobID != nil {
			fired++
			if err := insertEvent(ctx, tx, "enqueued", *jobID, "", 0, 0, fmt.Sprintf("fired by schedule %s (%s)", s.Name, s.Spec)); err != nil {
				return fired, err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE baton_schedules
			SET next_run_at = $2, last_run_at = $3, last_job_id = coalesce($4, last_job_id), enabled = $5, updated_at = now()
			WHERE id = $1`, s.ID, next, s.NextRunAt, jobID, enabled); err != nil {
			return fired, err
		}
	}
	return fired, nil
}
