// Package server is Baton's HTTP API, Prometheus endpoint and live dashboard.
package server

import (
	"context"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vhmkalinga/baton"
)

//go:embed static
var static embed.FS

// Config configures a Server.
type Config struct {
	Token   string // bearer token for requests that change state; empty disables the check
	Demo    bool   // demo panel and endpoints
	Chaos   bool   // endpoints that kill or freeze chaos-enabled workers
	Version string
	Logger  *slog.Logger
}

// Server serves the API and dashboard.
type Server struct {
	pool   *pgxpool.Pool
	client *baton.Client
	cfg    Config
	log    *slog.Logger
	hub    *hub
}

// New returns a server that reads and writes through pool.
func New(pool *pgxpool.Pool, cfg Config) *Server {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	s := &Server{pool: pool, client: baton.NewClient(pool), cfg: cfg, log: cfg.Logger}
	s.hub = newHub(s)
	return s
}

// Handler returns the HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /readyz", s.ready)
	mux.HandleFunc("GET /metrics", s.metrics)

	mux.HandleFunc("GET /api/v1/ws", s.hub.serve)
	mux.HandleFunc("GET /api/v1/snapshot", s.getSnapshot)
	mux.HandleFunc("POST /api/v1/jobs", s.auth(s.enqueue))
	mux.HandleFunc("GET /api/v1/jobs", s.listJobs)
	mux.HandleFunc("GET /api/v1/jobs/{id}", s.getJob)
	mux.HandleFunc("POST /api/v1/jobs/{id}/retry", s.auth(s.jobAction(s.client.Retry)))
	mux.HandleFunc("POST /api/v1/jobs/{id}/cancel", s.auth(s.jobAction(s.client.Cancel)))
	mux.HandleFunc("DELETE /api/v1/jobs/{id}", s.auth(s.deleteJob))
	mux.HandleFunc("GET /api/v1/schedules", s.listSchedules)
	mux.HandleFunc("PUT /api/v1/schedules/{name}", s.auth(s.putSchedule))
	mux.HandleFunc("POST /api/v1/schedules/{name}/pause", s.auth(s.setSchedule(false)))
	mux.HandleFunc("POST /api/v1/schedules/{name}/resume", s.auth(s.setSchedule(true)))
	mux.HandleFunc("DELETE /api/v1/schedules/{name}", s.auth(s.deleteSchedule))
	mux.HandleFunc("GET /api/v1/nodes", s.listNodes)
	mux.HandleFunc("GET /api/v1/leader", s.getLeader)
	mux.HandleFunc("GET /api/v1/stats", s.getStats)
	mux.HandleFunc("GET /api/v1/events", s.listEvents)
	if s.cfg.Chaos {
		mux.HandleFunc("POST /api/v1/nodes/{id}/chaos", s.auth(s.chaos))
	}
	if s.cfg.Demo {
		mux.HandleFunc("POST /api/v1/demo/transfers", s.auth(s.demoTransfers))
		mux.HandleFunc("GET /api/v1/demo/check", s.demoCheck)
	}

	files, _ := fs.Sub(static, "static")
	mux.Handle("GET /", http.FileServerFS(files))

	// Reject cross-site requests that change state, so a page on another
	// site cannot drive a server that runs without a token.
	return s.headers(s.recover(http.NewCrossOriginProtection().Handler(mux)))
}

// Run serves on addr and keeps the dashboard feed running until ctx ends.
func (s *Server) Run(ctx context.Context, addr string) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	hubDone := make(chan struct{})
	go func() {
		defer close(hubDone)
		s.hub.run(ctx)
	}()
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	s.log.Info("http server listening", "addr", addr)

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := srv.Shutdown(shutdownCtx)
	<-hubDone
	return err
}

func (s *Server) headers(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'self'; connect-src 'self' ws: wss:; img-src 'self' data:; "+
			"style-src 'self'; script-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) recover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				s.log.Error("handler panicked", "path", r.URL.Path, "panic", v)
				writeError(w, http.StatusInternalServerError, "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.Token != "" {
			got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok || subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.Token)) != 1 {
				w.Header().Set("WWW-Authenticate", `Bearer realm="baton"`)
				writeError(w, http.StatusUnauthorized, "a valid bearer token is required")
				return
			}
		}
		next(w, r)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// fail maps library errors to HTTP statuses.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	var invalid *baton.ValidationError
	switch {
	case errors.As(err, &invalid):
		writeError(w, http.StatusBadRequest, invalid.Msg)
	case errors.Is(err, baton.ErrNotFound):
		writeError(w, http.StatusNotFound, "not found")
	case errors.Is(err, baton.ErrConflict):
		writeError(w, http.StatusConflict, strings.TrimPrefix(err.Error(), "baton: conflict: "))
	case errors.Is(err, context.Canceled):
		// the client went away
	default:
		s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

// decode reads a JSON body of at most 1 MiB with no unknown fields.
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "job id must be a positive integer")
		return 0, false
	}
	return id, true
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.pool.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	_, _ = w.Write([]byte("ok\n"))
}
