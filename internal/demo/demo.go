// Package demo holds the job handlers and checks behind `baton demo`.
//
// The demo's main job, demo.transfer, "moves money": it works for a few
// seconds and then writes one row to a ledger inside its completion
// transaction. The ledger deliberately has no unique constraint, so if a job
// were ever applied twice the duplicate would be visible to Check.
package demo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vhmkalinga/baton"
)

// Setup creates the demo ledger. It is idempotent.
func Setup(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS baton_demo_ledger (
			id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			job_id       bigint NOT NULL, -- not unique on purpose: duplicates must be detectable
			amount_cents bigint NOT NULL,
			node_id      text NOT NULL,
			fence        bigint NOT NULL,
			applied_at   timestamptz NOT NULL DEFAULT clock_timestamp()
		);
		CREATE INDEX IF NOT EXISTS baton_demo_ledger_job ON baton_demo_ledger (job_id)`)
	return err
}

// TransferArgs are the arguments of a demo.transfer job.
type TransferArgs struct {
	Account     string `json:"account"`
	AmountCents int64  `json:"amount_cents"`
	WorkMS      int    `json:"work_ms"`
}

// FlakyArgs are the arguments of a demo.flaky job.
type FlakyArgs struct {
	FailRate float64 `json:"fail_rate"`
	WorkMS   int     `json:"work_ms"`
}

// Handlers returns the demo job handlers.
func Handlers(pool *pgxpool.Pool) map[string]baton.Handler {
	return map[string]baton.Handler{
		"demo.transfer": transfer,
		"demo.flaky":    flaky,
		"demo.broken":   broken,
		"demo.report":   func(ctx context.Context, job *baton.Job) error { return report(ctx, pool, job) },
	}
}

func transfer(ctx context.Context, job *baton.Job) error {
	var a TransferArgs
	if err := json.Unmarshal(job.Args, &a); err != nil || a.AmountCents <= 0 {
		return baton.Permanent(fmt.Errorf("invalid transfer arguments: %s", job.Args))
	}
	// Like many real handlers, this "payment call" does not notice
	// cancellation while it works. A worker that was paused past its lease
	// still finishes and tries to commit; the fencing token is what stops it.
	time.Sleep(time.Duration(a.WorkMS) * time.Millisecond)
	if err := job.SetResult(map[string]any{"account": a.Account, "applied_cents": a.AmountCents}); err != nil {
		return err
	}
	return job.Complete(ctx, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO baton_demo_ledger (job_id, amount_cents, node_id, fence)
			VALUES ($1, $2, $3, $4)`, job.ID, a.AmountCents, *job.WorkerID, *job.Fence)
		return err
	})
}

func flaky(ctx context.Context, job *baton.Job) error {
	var a FlakyArgs
	_ = json.Unmarshal(job.Args, &a)
	if err := sleep(ctx, time.Duration(a.WorkMS)*time.Millisecond); err != nil {
		return err
	}
	if rand.Float64() < a.FailRate {
		return errors.New("upstream timed out after 3s (simulated)")
	}
	return job.SetResult(map[string]any{"attempts_needed": job.Attempt})
}

func broken(ctx context.Context, job *baton.Job) error {
	if err := sleep(ctx, 300*time.Millisecond); err != nil {
		return err
	}
	return errors.New("card declined: account closed (simulated)")
}

func report(ctx context.Context, pool *pgxpool.Pool, job *baton.Job) error {
	var rows, cents int64
	if err := pool.QueryRow(ctx, `SELECT count(*), coalesce(sum(amount_cents), 0) FROM baton_demo_ledger`).Scan(&rows, &cents); err != nil {
		return err
	}
	return job.SetResult(map[string]any{"ledger_rows": rows, "ledger_cents": cents})
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// Batch summarises enqueued transfers.
type Batch struct {
	Jobs       int   `json:"jobs"`
	TotalCents int64 `json:"total_cents"`
}

var accounts = []string{"acme", "globex", "initech", "umbrella", "hooli", "stark", "wayne", "tyrell"}

// EnqueueTransfers adds n transfer jobs, each working for a random time
// between minWork and maxWork.
func EnqueueTransfers(ctx context.Context, c *baton.Client, n int, minWork, maxWork time.Duration) (Batch, error) {
	var b Batch
	if maxWork <= minWork {
		maxWork = minWork + time.Millisecond
	}
	for range n {
		args := TransferArgs{
			Account:     accounts[rand.IntN(len(accounts))],
			AmountCents: 100 + rand.Int64N(99_900),
			WorkMS:      int((minWork + rand.N(maxWork-minWork)).Milliseconds()),
		}
		if _, _, err := c.Enqueue(ctx, baton.EnqueueParams{
			Kind: "demo.transfer", Args: args, MaxAttempts: 10, Timeout: time.Minute,
		}); err != nil {
			return b, err
		}
		b.Jobs++
		b.TotalCents += args.AmountCents
	}
	return b, nil
}

// Guarantees compares the demo's transfer jobs with the ledger.
type Guarantees struct {
	Transfers       int64 `json:"transfers"`        // transfer jobs enqueued
	Succeeded       int64 `json:"succeeded"`        // ... that succeeded
	Pending         int64 `json:"pending"`          // ... not finished yet
	Failed          int64 `json:"failed"`           // ... dead-lettered or cancelled
	LedgerRows      int64 `json:"ledger_rows"`      // effects applied
	Duplicates      int64 `json:"duplicates"`       // ledger rows beyond one per job
	Missing         int64 `json:"missing"`          // succeeded jobs with no ledger row
	Orphans         int64 `json:"orphans"`          // ledger rows for jobs that did not succeed
	ExpectedCents   int64 `json:"expected_cents"`   // sum of succeeded transfers' amounts
	LedgerCents     int64 `json:"ledger_cents"`     // sum of ledger rows
	Rescued         int64 `json:"rescued"`          // transfers taken back from a silent worker
	FenceRejections int64 `json:"fence_rejections"` // stale writes refused by the database
	CompletionsLate int64 `json:"completions_late"` // ... of which were completions
	LeaderElections int64 `json:"leader_elections"` // terms started
	NodesLost       int64 `json:"nodes_lost"`       // nodes the leader marked lost
}

// Holds reports whether no transfer was applied twice or without completing.
func (g Guarantees) Holds() bool {
	return g.Duplicates == 0 && g.Missing == 0 && g.Orphans == 0 && g.LedgerCents == g.ExpectedCents
}

// Done reports whether every transfer has finished.
func (g Guarantees) Done() bool { return g.Pending == 0 }

// Check reads the guarantees in one snapshot, so they are consistent with
// each other even while jobs run.
func Check(ctx context.Context, db baton.DB) (Guarantees, error) {
	var g Guarantees
	err := db.QueryRow(ctx, `
		WITH t AS (
			SELECT id, state, (args->>'amount_cents')::bigint AS cents FROM baton_jobs WHERE kind = 'demo.transfer'
		), l AS (
			SELECT job_id, count(*) AS n, sum(amount_cents) AS cents FROM baton_demo_ledger GROUP BY job_id
		)
		SELECT
			(SELECT count(*) FROM t),
			(SELECT count(*) FROM t WHERE state = 'succeeded'),
			(SELECT count(*) FROM t WHERE state NOT IN ('succeeded', 'dead', 'cancelled')),
			(SELECT count(*) FROM t WHERE state IN ('dead', 'cancelled')),
			(SELECT coalesce(sum(n), 0) FROM l),
			(SELECT coalesce(sum(n - 1), 0) FROM l),
			(SELECT count(*) FROM t LEFT JOIN l ON l.job_id = t.id WHERE t.state = 'succeeded' AND l.job_id IS NULL),
			(SELECT count(*) FROM l LEFT JOIN t ON t.id = l.job_id WHERE t.state IS DISTINCT FROM 'succeeded'),
			(SELECT coalesce(sum(cents), 0) FROM t WHERE state = 'succeeded'),
			(SELECT coalesce(sum(cents), 0) FROM l),
			(SELECT count(DISTINCT e.job_id) FROM baton_events e JOIN t ON t.id = e.job_id WHERE e.kind = 'lease_expired'),
			(SELECT count(*) FROM baton_events WHERE kind = 'fence_rejected'),
			(SELECT count(*) FROM baton_events WHERE kind = 'fence_rejected' AND message LIKE 'completion %'),
			(SELECT count(*) FROM baton_events WHERE kind = 'leader_elected'),
			(SELECT count(*) FROM baton_events WHERE kind = 'node_lost')`).Scan(
		&g.Transfers, &g.Succeeded, &g.Pending, &g.Failed, &g.LedgerRows, &g.Duplicates, &g.Missing, &g.Orphans,
		&g.ExpectedCents, &g.LedgerCents, &g.Rescued, &g.FenceRejections, &g.CompletionsLate, &g.LeaderElections,
		&g.NodesLost)
	return g, err
}
