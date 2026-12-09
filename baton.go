// Package baton is a distributed job queue and scheduler backed by PostgreSQL.
//
// Workers claim jobs with SELECT ... FOR UPDATE SKIP LOCKED. Each claim takes
// a lease on the job and a fencing token from a sequence that never repeats.
// A worker can only record a job's outcome while it still holds the current
// token, so a worker that was presumed dead and replaced cannot finish the job
// a second time. Handlers that write to the same database can commit their
// side effects in the completion transaction (see Job.Complete), which makes
// those effects happen exactly once even though execution is at-least-once.
//
// One node at a time holds the leader lease. The leader rescues jobs whose
// lease expired, enqueues recurring schedules, marks silent nodes as lost and
// prunes history. Each of those duties is also safe to run twice, so the
// lease is an efficiency measure, not the only thing protecting correctness.
package baton

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// State is where a job is in its life cycle.
type State string

const (
	StateScheduled State = "scheduled" // waiting for its run time
	StateAvailable State = "available" // ready for a worker
	StateRunning   State = "running"   // leased by a worker
	StateRetryable State = "retryable" // failed, waiting for its backoff to end
	StateSucceeded State = "succeeded"
	StateDead      State = "dead" // in the dead-letter queue
	StateCancelled State = "cancelled"
)

// Job is a unit of work and its current state.
type Job struct {
	ID             int64           `json:"id"`
	Queue          string          `json:"queue"`
	Kind           string          `json:"kind"`
	Args           json.RawMessage `json:"args"`
	State          State           `json:"state"`
	Priority       int             `json:"priority"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`
	TimeoutSeconds *int            `json:"timeout_seconds,omitempty"`
	RunAt          time.Time       `json:"run_at"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
	ScheduleID     *int64          `json:"schedule_id,omitempty"`
	Fence          *int64          `json:"fence,omitempty"`
	WorkerID       *string         `json:"worker_id,omitempty"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	AttemptedAt    *time.Time      `json:"attempted_at,omitempty"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
	LastError      *string         `json:"last_error,omitempty"`
	Result         json.RawMessage `json:"result,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`

	run *execution // set while a worker runs the job
}

// Event is one entry in the audit trail of a job or of the cluster.
type Event struct {
	ID      int64     `json:"id"`
	At      time.Time `json:"at"`
	Kind    string    `json:"kind"`
	JobID   *int64    `json:"job_id,omitempty"`
	NodeID  *string   `json:"node_id,omitempty"`
	Attempt *int      `json:"attempt,omitempty"`
	Fence   *int64    `json:"fence,omitempty"`
	Message string    `json:"message"`
}

// Node is a registered server or worker process.
type Node struct {
	ID          string     `json:"id"`
	Name        string     `json:"name"`
	Kind        string     `json:"kind"`
	Host        string     `json:"host"`
	PID         int        `json:"pid"`
	Version     string     `json:"version"`
	Queues      []string   `json:"queues"`
	Concurrency int        `json:"concurrency"`
	HeartbeatMS int        `json:"heartbeat_ms"`
	LeaseMS     int        `json:"lease_ms"` // job lease length, zero for servers
	Elect       bool       `json:"elect"`
	Chaos       bool       `json:"chaos"`
	State       string     `json:"state"`
	StartedAt   time.Time  `json:"started_at"`
	HeartbeatAt time.Time  `json:"heartbeat_at"`
	StoppedAt   *time.Time `json:"stopped_at,omitempty"`
	Processed   int64      `json:"processed"`
	Failed      int64      `json:"failed"`
}

// Leader describes the current leader lease.
type Leader struct {
	NodeID     string    `json:"node_id"`
	Term       int64     `json:"term"`
	AcquiredAt time.Time `json:"acquired_at"`
	RenewedAt  time.Time `json:"renewed_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	Valid      bool      `json:"valid"` // false once the lease has expired
}

var (
	// ErrNotFound is returned when a job, schedule or node does not exist.
	ErrNotFound = errors.New("baton: not found")
	// ErrConflict is returned when a request does not fit the current state,
	// such as retrying a running job or reusing an idempotency key for a
	// different job.
	ErrConflict = errors.New("baton: conflict")
	// ErrLeaseLost is returned when a worker tries to record an outcome for a
	// job it no longer holds: its lease expired and the job was given to
	// another worker, or it already finished.
	ErrLeaseLost = errors.New("baton: lease lost; the job belongs to another attempt")
)

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent marks an error as not worth retrying: the job goes straight to
// the dead-letter queue.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent reports whether err was wrapped with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// DB is the subset of pgx that both a pool and a transaction provide.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const jobColumns = `id, queue, kind, args, state, priority, attempt, max_attempts, timeout_seconds,
	run_at, idempotency_key, schedule_id, fence, worker_id, lease_expires_at, attempted_at,
	finished_at, last_error, result, created_at, updated_at`

func scanJob(row pgx.Row) (*Job, error) {
	var j Job
	var args, result []byte
	err := row.Scan(&j.ID, &j.Queue, &j.Kind, &args, &j.State, &j.Priority, &j.Attempt, &j.MaxAttempts,
		&j.TimeoutSeconds, &j.RunAt, &j.IdempotencyKey, &j.ScheduleID, &j.Fence, &j.WorkerID,
		&j.LeaseExpiresAt, &j.AttemptedAt, &j.FinishedAt, &j.LastError, &result, &j.CreatedAt, &j.UpdatedAt)
	if err != nil {
		return nil, err
	}
	j.Args = json.RawMessage(args)
	if result != nil {
		j.Result = json.RawMessage(result)
	}
	return &j, nil
}

func collectJobs(rows pgx.Rows) ([]*Job, error) {
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Job, error) { return scanJob(row) })
}

const eventColumns = `id, at, kind, job_id, node_id, attempt, fence, message`

func collectEvents(rows pgx.Rows) ([]Event, error) {
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Event, error) {
		var e Event
		err := row.Scan(&e.ID, &e.At, &e.Kind, &e.JobID, &e.NodeID, &e.Attempt, &e.Fence, &e.Message)
		return e, err
	})
}

const nodeColumns = `id, name, kind, host, pid, version, queues, concurrency, heartbeat_ms, lease_ms, elect, chaos,
	state, started_at, heartbeat_at, stopped_at, processed, failed`

func scanNode(row pgx.Row) (Node, error) {
	var n Node
	err := row.Scan(&n.ID, &n.Name, &n.Kind, &n.Host, &n.PID, &n.Version, &n.Queues, &n.Concurrency,
		&n.HeartbeatMS, &n.LeaseMS, &n.Elect, &n.Chaos, &n.State, &n.StartedAt, &n.HeartbeatAt, &n.StoppedAt,
		&n.Processed, &n.Failed)
	return n, err
}

// insertEvent records an audit event. Pass zero values for fields that do not apply.
func insertEvent(ctx context.Context, db DB, kind string, jobID int64, nodeID string, attempt int, fence int64, message string) error {
	_, err := db.Exec(ctx, `INSERT INTO baton_events (kind, job_id, node_id, attempt, fence, message)
		VALUES ($1, NULLIF($2::bigint, 0), NULLIF($3::text, ''), NULLIF($4::integer, 0), NULLIF($5::bigint, 0), $6)`,
		kind, jobID, nodeID, attempt, fence, message)
	return err
}
