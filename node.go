package baton

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// node is a process's row in baton_nodes.
type node struct {
	pool        *pgxpool.Pool
	id          string
	name        string
	kind        string
	queues      []string
	concurrency int
	heartbeat   time.Duration
	lease       time.Duration // job lease length, zero for servers
	elect       bool
	chaos       bool
	version     string
	log         *slog.Logger
}

func defaultName(kind string) string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		return kind
	}
	return host
}

func randomSuffix() string {
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (n *node) register(ctx context.Context) error {
	host, _ := os.Hostname()
	return pgx.BeginFunc(ctx, n.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO baton_nodes (id, name, kind, host, pid, version, queues, concurrency, heartbeat_ms, lease_ms, elect, chaos)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
			ON CONFLICT (id) DO UPDATE SET
				name = EXCLUDED.name, host = EXCLUDED.host, pid = EXCLUDED.pid, version = EXCLUDED.version,
				queues = EXCLUDED.queues, concurrency = EXCLUDED.concurrency, heartbeat_ms = EXCLUDED.heartbeat_ms, lease_ms = EXCLUDED.lease_ms,
				elect = EXCLUDED.elect, chaos = EXCLUDED.chaos, state = 'active', started_at = now(),
				heartbeat_at = now(), stopped_at = NULL`,
			n.id, n.name, n.kind, host, os.Getpid(), n.version, n.queues, n.concurrency,
			n.heartbeat.Milliseconds(), n.lease.Milliseconds(), n.elect, n.chaos)
		if err != nil {
			return err
		}
		msg := fmt.Sprintf("%s started on %s, pid %d", n.kind, host, os.Getpid())
		if n.kind == "worker" {
			msg += fmt.Sprintf(", %d slots on %v", n.concurrency, n.queues)
		}
		return insertEvent(ctx, tx, "node_started", 0, n.id, 0, 0, msg)
	})
}

// beat records a heartbeat and the node's current state. A node that the
// leader had marked lost records that it is back.
func (n *node) beat(ctx context.Context, state string, processed, failed int64) error {
	var prev string
	err := n.pool.QueryRow(ctx, `
		WITH prev AS (SELECT state FROM baton_nodes WHERE id = $1 FOR UPDATE)
		UPDATE baton_nodes SET heartbeat_at = now(), state = $2, processed = $3, failed = $4
		FROM prev WHERE baton_nodes.id = $1
		RETURNING prev.state`, n.id, state, processed, failed).Scan(&prev)
	if errors.Is(err, pgx.ErrNoRows) {
		n.log.Warn("node row was pruned; registering again")
		return n.register(ctx)
	}
	if err != nil {
		return err
	}
	if prev == "lost" {
		n.log.Warn("heartbeating again after the leader marked this node lost")
		return insertEvent(ctx, n.pool, "node_returned", 0, n.id, 0, 0,
			n.id+" is heartbeating again after being marked lost; its old leases are void")
	}
	return nil
}

func (n *node) setState(ctx context.Context, state, message string) error {
	return pgx.BeginFunc(ctx, n.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE baton_nodes SET state = $2, heartbeat_at = now(),
			stopped_at = CASE WHEN $2 = 'stopped' THEN now() END WHERE id = $1`, n.id, state)
		if err != nil {
			return err
		}
		return insertEvent(ctx, tx, "node_"+state, 0, n.id, 0, 0, message)
	})
}

// pauseGate freezes a process's database writes for the chaos "freeze"
// command, which simulates a long garbage-collection pause or a partition.
type pauseGate struct{ until atomic.Int64 }

func (g *pauseGate) pause(d time.Duration) { g.until.Store(time.Now().Add(d).UnixNano()) }

func (g *pauseGate) paused() bool { return g != nil && time.Now().UnixNano() < g.until.Load() }

func (g *pauseGate) wait(ctx context.Context) error {
	for g.paused() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil
}

// NodeConfig configures a process that registers itself but runs no jobs,
// such as the API server.
type NodeConfig struct {
	ID          string        // default: Name plus a random suffix
	Name        string        // default: host name
	Heartbeat   time.Duration // default 2s
	Coordinate  bool          // take part in leader election
	Coordinator CoordinatorConfig
	Version     string
	Logger      *slog.Logger
}

// RunNode registers a server node and heartbeats until ctx is done. With
// Coordinate set it also takes part in leader election.
func RunNode(ctx context.Context, pool *pgxpool.Pool, cfg NodeConfig) error {
	if cfg.Name == "" {
		cfg.Name = defaultName("server")
	}
	if cfg.ID == "" {
		cfg.ID = cfg.Name + "-" + randomSuffix()
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = 2 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	log := cfg.Logger.With("node", cfg.ID)
	n := &node{pool: pool, id: cfg.ID, name: cfg.Name, kind: "server", queues: []string{},
		heartbeat: cfg.Heartbeat, elect: cfg.Coordinate, version: cfg.Version, log: log}
	if err := n.register(ctx); err != nil {
		return fmt.Errorf("register node: %w", err)
	}

	done := make(chan struct{})
	if cfg.Coordinate {
		coord := NewCoordinator(pool, cfg.ID, cfg.Coordinator, log)
		go func() {
			defer close(done)
			coord.Run(ctx)
		}()
	} else {
		close(done)
	}

	t := time.NewTicker(cfg.Heartbeat)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			<-done
			stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer cancel()
			return n.setState(stopCtx, "stopped", n.id+" stopped cleanly")
		case <-t.C:
			if err := n.beat(ctx, "active", 0, 0); err != nil && ctx.Err() == nil {
				log.Warn("heartbeat failed", "err", err)
			}
		}
	}
}
