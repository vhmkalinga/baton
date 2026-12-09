package server

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/jackc/pgx/v5"

	"github.com/vhmkalinga/baton"
	"github.com/vhmkalinga/baton/internal/demo"
)

// snapshot is everything the dashboard shows, pushed over the WebSocket.
type snapshot struct {
	Type       string                  `json:"type"`
	Now        time.Time               `json:"now"`
	Version    string                  `json:"version"`
	Demo       bool                    `json:"demo"`
	Chaos      bool                    `json:"chaos"`
	Auth       bool                    `json:"auth"`
	Leader     *baton.Leader           `json:"leader"`
	Stats      baton.Stats             `json:"stats"`
	Nodes      []nodeView              `json:"nodes"`
	Jobs       map[string][]*baton.Job `json:"jobs"`
	Schedules  []*baton.Schedule       `json:"schedules"`
	Events     []baton.Event           `json:"events"`
	Notable    []baton.Event           `json:"notable"` // events other than enqueued, claimed and succeeded
	Throughput []bucket                `json:"throughput"`
	Guarantees *demo.Guarantees        `json:"guarantees,omitempty"`
}

type nodeView struct {
	baton.Node
	HeartbeatAgeMS int64        `json:"heartbeat_age_ms"`
	Leader         bool         `json:"leader"`
	Running        []runningJob `json:"running"`
}

type runningJob struct {
	ID             int64     `json:"id"`
	Kind           string    `json:"kind"`
	Attempt        int       `json:"attempt"`
	MaxAttempts    int       `json:"max_attempts"`
	Fence          int64     `json:"fence"`
	AttemptedAt    time.Time `json:"attempted_at"`
	LeaseExpiresAt time.Time `json:"lease_expires_at"`
}

// bucket counts outcomes in a five-second window.
type bucket struct {
	At        time.Time `json:"at"`
	Succeeded int       `json:"succeeded"`
	Failed    int       `json:"failed"`
	Rescued   int       `json:"rescued"`
}

const listLimit = 25

func (s *Server) snapshot(ctx context.Context) (*snapshot, error) {
	snap := &snapshot{
		Type: "snapshot", Version: s.cfg.Version, Demo: s.cfg.Demo, Chaos: s.cfg.Chaos, Auth: s.cfg.Token != "",
		Jobs: map[string][]*baton.Job{},
	}
	if err := s.pool.QueryRow(ctx, "SELECT now()").Scan(&snap.Now); err != nil {
		return nil, err
	}
	var err error
	if snap.Leader, err = s.client.Leader(ctx); err != nil && err != baton.ErrNotFound {
		return nil, err
	}
	if snap.Stats, err = s.client.Stats(ctx); err != nil {
		return nil, err
	}
	if snap.Nodes, err = s.nodes(ctx, snap.Leader); err != nil {
		return nil, err
	}
	for _, view := range []string{"ready", "waiting", "retrying", "dead", "succeeded", "cancelled"} {
		if snap.Jobs[view], err = s.client.Jobs(ctx, baton.ListParams{State: view, Limit: listLimit}); err != nil {
			return nil, err
		}
	}
	if snap.Jobs["running"], err = s.client.Jobs(ctx, baton.ListParams{State: "running", Limit: 100}); err != nil {
		return nil, err
	}
	if snap.Schedules, err = s.client.Schedules(ctx); err != nil {
		return nil, err
	}
	if snap.Events, err = s.client.Events(ctx, baton.EventQuery{Limit: 60}); err != nil {
		return nil, err
	}
	if snap.Notable, err = s.client.Events(ctx, baton.EventQuery{Limit: 60, Notable: true}); err != nil {
		return nil, err
	}
	if snap.Throughput, err = s.throughput(ctx, snap.Now); err != nil {
		return nil, err
	}
	if s.cfg.Demo {
		g, err := demo.Check(ctx, s.pool)
		if err != nil {
			return nil, err
		}
		snap.Guarantees = &g
	}
	return snap, nil
}

// nodes returns live nodes plus those that stopped or went silent in the
// last minute, with the jobs each one holds.
func (s *Server) nodes(ctx context.Context, leader *baton.Leader) ([]nodeView, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, name, kind, host, pid, version, queues, concurrency, heartbeat_ms, lease_ms,
			elect, chaos, state, started_at, heartbeat_at, stopped_at, processed, failed,
			(extract(epoch FROM now() - heartbeat_at) * 1000)::bigint
		FROM baton_nodes
		WHERE state IN ('active', 'draining') OR heartbeat_at > now() - interval '60 seconds'
		ORDER BY kind DESC, started_at, id`)
	if err != nil {
		return nil, err
	}
	views, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (nodeView, error) {
		var v nodeView
		n := &v.Node
		err := row.Scan(&n.ID, &n.Name, &n.Kind, &n.Host, &n.PID, &n.Version, &n.Queues, &n.Concurrency,
			&n.HeartbeatMS, &n.LeaseMS, &n.Elect, &n.Chaos, &n.State, &n.StartedAt, &n.HeartbeatAt, &n.StoppedAt,
			&n.Processed, &n.Failed, &v.HeartbeatAgeMS)
		v.Running = []runningJob{}
		v.Leader = leader != nil && leader.Valid && leader.NodeID == n.ID
		return v, err
	})
	if err != nil {
		return nil, err
	}

	rows, err = s.pool.Query(ctx, `SELECT id, kind, attempt, max_attempts, fence, worker_id, attempted_at, lease_expires_at
		FROM baton_jobs WHERE state = 'running' ORDER BY attempted_at, id`)
	if err != nil {
		return nil, err
	}
	byNode := map[string][]runningJob{}
	for rows.Next() {
		var j runningJob
		var worker string
		if err := rows.Scan(&j.ID, &j.Kind, &j.Attempt, &j.MaxAttempts, &j.Fence, &worker, &j.AttemptedAt, &j.LeaseExpiresAt); err != nil {
			rows.Close()
			return nil, err
		}
		byNode[worker] = append(byNode[worker], j)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range views {
		if jobs := byNode[views[i].ID]; jobs != nil {
			views[i].Running = jobs
		}
	}
	return views, nil
}

func (s *Server) throughput(ctx context.Context, now time.Time) ([]bucket, error) {
	const width = 5 * time.Second
	const count = 60
	end := now.Truncate(width)
	start := end.Add(-(count - 1) * width)
	rows, err := s.pool.Query(ctx, `
		SELECT date_bin('5 seconds', at, TIMESTAMPTZ '2000-01-01 00:00:00+00') AS bucket,
			count(*) FILTER (WHERE kind = 'succeeded'),
			count(*) FILTER (WHERE kind IN ('failed', 'dead_lettered')),
			count(*) FILTER (WHERE kind = 'lease_expired')
		FROM baton_events
		WHERE kind IN ('succeeded', 'failed', 'dead_lettered', 'lease_expired') AND at >= $1
		GROUP BY 1`, start)
	if err != nil {
		return nil, err
	}
	found := map[int64]bucket{}
	for rows.Next() {
		var b bucket
		if err := rows.Scan(&b.At, &b.Succeeded, &b.Failed, &b.Rescued); err != nil {
			rows.Close()
			return nil, err
		}
		found[b.At.Unix()] = b
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]bucket, count)
	for i := range out {
		at := start.Add(time.Duration(i) * width)
		b := found[at.Unix()]
		b.At = at
		out[i] = b
	}
	return out, nil
}

// hub pushes a fresh snapshot to every dashboard whenever an event is
// recorded (Postgres NOTIFY), and at least once a second so heartbeat ages
// keep moving. Bursts are coalesced to at most five snapshots a second.
type hub struct {
	s       *Server
	mu      sync.Mutex
	clients map[chan []byte]struct{}
	kick    chan struct{}
}

func newHub(s *Server) *hub {
	return &hub{s: s, clients: map[chan []byte]struct{}{}, kick: make(chan struct{}, 1)}
}

func (h *hub) trigger() {
	select {
	case h.kick <- struct{}{}:
	default:
	}
}

func (h *hub) run(ctx context.Context) {
	go h.listen(ctx)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var last time.Time
	failures := 0
	for {
		select {
		case <-ctx.Done():
			h.closeAll()
			return
		case <-ticker.C:
		case <-h.kick:
		}
		if wait := 200*time.Millisecond - time.Since(last); wait > 0 {
			select {
			case <-ctx.Done():
				h.closeAll()
				return
			case <-time.After(wait):
			}
		}
		select { // fold a kick that arrived while waiting into this refresh
		case <-h.kick:
		default:
		}
		last = time.Now()
		if h.count() == 0 {
			continue
		}
		snap, err := h.s.snapshot(ctx)
		if err != nil {
			if failures++; failures == 1 || failures%60 == 0 {
				h.s.log.Warn("dashboard snapshot failed", "err", err)
			}
			continue
		}
		failures = 0
		data, err := json.Marshal(snap)
		if err != nil {
			h.s.log.Error("encode snapshot", "err", err)
			continue
		}
		h.broadcast(data)
	}
}

func (h *hub) listen(ctx context.Context) {
	for ctx.Err() == nil {
		conn, err := h.s.pool.Acquire(ctx)
		if err == nil {
			_, err = conn.Exec(ctx, "LISTEN baton_events")
			for err == nil {
				_, err = conn.Conn().WaitForNotification(ctx)
				if err == nil {
					h.trigger()
				}
			}
			// The connection still listens, so it must not go back to the pool.
			_ = conn.Hijack().Close(context.WithoutCancel(ctx))
		}
		if ctx.Err() != nil {
			return
		}
		h.s.log.Warn("dashboard listener stopped; reconnecting", "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

func (h *hub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

func (h *hub) broadcast(data []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.clients {
		// Each snapshot is complete, so a slow client only needs the newest.
		select {
		case c <- data:
		default:
			select {
			case <-c:
			default:
			}
			select {
			case c <- data:
			default:
			}
		}
	}
}

func (h *hub) closeAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.clients {
		close(c)
		delete(h.clients, c)
	}
}

// serve upgrades to a WebSocket. The library rejects cross-origin upgrades.
func (h *hub) serve(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	send := make(chan []byte, 1)
	h.mu.Lock()
	h.clients[send] = struct{}{}
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		if _, ok := h.clients[send]; ok {
			delete(h.clients, send)
		}
		h.mu.Unlock()
	}()
	h.trigger()

	ctx := conn.CloseRead(r.Context())
	for {
		select {
		case <-ctx.Done():
			return
		case data, ok := <-send:
			if !ok {
				_ = conn.Close(websocket.StatusGoingAway, "server shutting down")
				return
			}
			wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := conn.Write(wctx, websocket.MessageText, data)
			cancel()
			if err != nil {
				return
			}
		}
	}
}
