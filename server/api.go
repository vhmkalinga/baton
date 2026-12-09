package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/vhmkalinga/baton"
	"github.com/vhmkalinga/baton/internal/demo"
)

type enqueueRequest struct {
	Kind           string          `json:"kind"`
	Args           json.RawMessage `json:"args"`
	Queue          string          `json:"queue"`
	Priority       int             `json:"priority"`
	MaxAttempts    int             `json:"max_attempts"`
	RunAt          *time.Time      `json:"run_at"`
	DelaySeconds   float64         `json:"delay_seconds"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	IdempotencyKey string          `json:"idempotency_key"`
}

func (s *Server) enqueue(w http.ResponseWriter, r *http.Request) {
	var req enqueueRequest
	if !decode(w, r, &req) {
		return
	}
	if req.RunAt != nil && req.DelaySeconds != 0 {
		writeError(w, http.StatusBadRequest, "use run_at or delay_seconds, not both")
		return
	}
	if req.DelaySeconds < 0 || req.TimeoutSeconds < 0 {
		writeError(w, http.StatusBadRequest, "delay_seconds and timeout_seconds cannot be negative")
		return
	}
	p := baton.EnqueueParams{
		Kind: req.Kind, Args: req.Args, Queue: req.Queue, Priority: req.Priority, MaxAttempts: req.MaxAttempts,
		Timeout: time.Duration(req.TimeoutSeconds) * time.Second, IdempotencyKey: req.IdempotencyKey,
	}
	if p.IdempotencyKey == "" {
		p.IdempotencyKey = r.Header.Get("Idempotency-Key")
	}
	switch {
	case req.RunAt != nil:
		p.RunAt = *req.RunAt
	case req.DelaySeconds > 0:
		p.RunAt = time.Now().Add(time.Duration(req.DelaySeconds * float64(time.Second)))
	}
	job, created, err := s.client.Enqueue(r.Context(), p)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
		w.Header().Set("Location", fmt.Sprintf("/api/v1/jobs/%d", job.ID))
	}
	writeJSON(w, status, job)
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	before, _ := strconv.ParseInt(q.Get("before"), 10, 64)
	jobs, err := s.client.Jobs(r.Context(), baton.ListParams{
		State: q.Get("state"), Queue: q.Get("queue"), Kind: q.Get("kind"), Limit: limit, BeforeID: before,
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	job, err := s.client.Job(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	events, err := s.client.JobEvents(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": job, "events": events})
}

func (s *Server) jobAction(action func(context.Context, int64) (*baton.Job, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, ok := pathID(w, r)
		if !ok {
			return
		}
		job, err := action(r.Context(), id)
		if err != nil {
			s.fail(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, job)
	}
}

func (s *Server) deleteJob(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	if err := s.client.Delete(r.Context(), id); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type scheduleRequest struct {
	Spec           string          `json:"spec"`
	Timezone       string          `json:"timezone"`
	Kind           string          `json:"kind"`
	Args           json.RawMessage `json:"args"`
	Queue          string          `json:"queue"`
	Priority       int             `json:"priority"`
	MaxAttempts    int             `json:"max_attempts"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	Paused         bool            `json:"paused"`
}

func (s *Server) listSchedules(w http.ResponseWriter, r *http.Request) {
	schedules, err := s.client.Schedules(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"schedules": schedules})
}

func (s *Server) putSchedule(w http.ResponseWriter, r *http.Request) {
	var req scheduleRequest
	if !decode(w, r, &req) {
		return
	}
	if req.TimeoutSeconds < 0 {
		writeError(w, http.StatusBadRequest, "timeout_seconds cannot be negative")
		return
	}
	sched, err := s.client.UpsertSchedule(r.Context(), baton.ScheduleParams{
		Name: r.PathValue("name"), Spec: req.Spec, Timezone: req.Timezone, Kind: req.Kind, Args: req.Args,
		Queue: req.Queue, Priority: req.Priority, MaxAttempts: req.MaxAttempts,
		Timeout: time.Duration(req.TimeoutSeconds) * time.Second, Paused: req.Paused,
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sched)
}

func (s *Server) setSchedule(enabled bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sched, err := s.client.SetScheduleEnabled(r.Context(), r.PathValue("name"), enabled)
		if err != nil {
			s.fail(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, sched)
	}
}

func (s *Server) deleteSchedule(w http.ResponseWriter, r *http.Request) {
	if err := s.client.DeleteSchedule(r.Context(), r.PathValue("name")); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) listNodes(w http.ResponseWriter, r *http.Request) {
	nodes, err := s.client.Nodes(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes})
}

func (s *Server) getLeader(w http.ResponseWriter, r *http.Request) {
	leader, err := s.client.Leader(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, leader)
}

func (s *Server) getStats(w http.ResponseWriter, r *http.Request) {
	stats, err := s.client.Stats(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	before, _ := strconv.ParseInt(q.Get("before"), 10, 64)
	notable, _ := strconv.ParseBool(q.Get("notable"))
	events, err := s.client.Events(r.Context(), baton.EventQuery{Limit: limit, BeforeID: before, Notable: notable})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Server) getSnapshot(w http.ResponseWriter, r *http.Request) {
	snap, err := s.snapshot(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

type chaosRequest struct {
	Action  string  `json:"action"`
	Seconds float64 `json:"seconds"`
}

// chaos asks a chaos-enabled worker to kill itself with SIGKILL or to freeze
// its heartbeats and writes. The command travels over LISTEN/NOTIFY, so it
// reaches workers on any machine.
func (s *Server) chaos(w http.ResponseWriter, r *http.Request) {
	var req chaosRequest
	if !decode(w, r, &req) {
		return
	}
	if req.Action != "kill" && req.Action != "freeze" {
		writeError(w, http.StatusBadRequest, `action must be "kill" or "freeze"`)
		return
	}
	if req.Action == "freeze" && (req.Seconds < 1 || req.Seconds > 300) {
		writeError(w, http.StatusBadRequest, "seconds must be between 1 and 300")
		return
	}
	id := r.PathValue("id")
	var chaosOn bool
	var state string
	err := s.pool.QueryRow(r.Context(), `SELECT chaos, state FROM baton_nodes WHERE id = $1`, id).Scan(&chaosOn, &state)
	if err != nil {
		writeError(w, http.StatusNotFound, "no such node")
		return
	}
	if !chaosOn || state != "active" {
		writeError(w, http.StatusConflict, "node is not an active worker with chaos enabled")
		return
	}
	payload, _ := json.Marshal(baton.ChaosCommand{Node: id, Action: req.Action, Seconds: req.Seconds})
	what := "kill itself with SIGKILL"
	if req.Action == "freeze" {
		what = fmt.Sprintf("freeze heartbeats and writes for %gs", req.Seconds)
	}
	if _, err := s.pool.Exec(r.Context(), `
		WITH e AS (INSERT INTO baton_events (kind, node_id, message) VALUES ('chaos', $1, $2))
		SELECT pg_notify('baton_chaos', $3)`, id, "dashboard asked "+id+" to "+what, string(payload)); err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "sent"})
}

func (s *Server) demoTransfers(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Count int `json:"count"`
	}
	if !decode(w, r, &req) {
		return
	}
	if req.Count < 1 || req.Count > 500 {
		writeError(w, http.StatusBadRequest, "count must be between 1 and 500")
		return
	}
	batch, err := demo.EnqueueTransfers(r.Context(), s.client, req.Count, time.Second, 4*time.Second)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, batch)
}

func (s *Server) demoCheck(w http.ResponseWriter, r *http.Request) {
	g, err := demo.Check(r.Context(), s.pool)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"guarantees": g, "holds": g.Holds(), "done": g.Done()})
}

// metrics writes Prometheus text format.
func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	stats, err := s.client.Stats(ctx)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var oldest float64
	if err := s.pool.QueryRow(ctx, `SELECT coalesce(extract(epoch FROM now() - min(run_at)), 0)
		FROM baton_jobs WHERE state IN ('scheduled', 'available', 'retryable') AND run_at <= now()`).Scan(&oldest); err != nil {
		s.fail(w, r, err)
		return
	}
	rows, err := s.pool.Query(ctx, `SELECT kind, state, count(*) FROM baton_nodes GROUP BY kind, state ORDER BY 1, 2`)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var nodes strings.Builder
	for rows.Next() {
		var kind, state string
		var n int64
		if err := rows.Scan(&kind, &state, &n); err != nil {
			rows.Close()
			s.fail(w, r, err)
			return
		}
		fmt.Fprintf(&nodes, "baton_nodes{kind=%q,state=%q} %d\n", kind, state, n)
	}
	rows.Close()
	var term int64
	if leader, err := s.client.Leader(ctx); err == nil && leader.Valid {
		term = leader.Term
	}

	var b strings.Builder
	b.WriteString("# HELP baton_jobs Jobs by state. ready = due now, waiting = scheduled for later, retrying = in backoff.\n# TYPE baton_jobs gauge\n")
	for _, m := range []struct {
		state string
		n     int64
	}{{"ready", stats.Ready}, {"waiting", stats.Waiting}, {"retrying", stats.Retrying}, {"running", stats.Running},
		{"succeeded", stats.Succeeded}, {"dead", stats.Dead}, {"cancelled", stats.Cancelled}} {
		fmt.Fprintf(&b, "baton_jobs{state=%q} %d\n", m.state, m.n)
	}
	b.WriteString("# HELP baton_oldest_ready_job_age_seconds How long the oldest due job has waited for a worker.\n# TYPE baton_oldest_ready_job_age_seconds gauge\n")
	fmt.Fprintf(&b, "baton_oldest_ready_job_age_seconds %g\n", oldest)
	b.WriteString("# HELP baton_nodes Registered processes by kind and state.\n# TYPE baton_nodes gauge\n")
	b.WriteString(nodes.String())
	b.WriteString("# HELP baton_leader_term Term of the current leader lease, 0 if none is valid.\n# TYPE baton_leader_term gauge\n")
	fmt.Fprintf(&b, "baton_leader_term %d\n", term)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = w.Write([]byte(b.String()))
}
