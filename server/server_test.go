package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/vhmkalinga/baton"
	"github.com/vhmkalinga/baton/internal/demo"
	"github.com/vhmkalinga/baton/internal/testdb"
)

func TestMain(m *testing.M) { os.Exit(testdb.Main(m, baton.Migrate)) }

func newTestServer(t *testing.T, cfg Config) (*httptest.Server, *Server) {
	t.Helper()
	pool := testdb.New(t)
	if err := demo.Setup(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	s := New(pool, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); s.hub.run(ctx) }()
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(func() { ts.Close(); cancel(); <-done })
	return ts, s
}

func call(t *testing.T, method, url, token, body string, headers ...string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(res.Body).Decode(&out)
	return res.StatusCode, out
}

func TestJobAPI(t *testing.T) {
	ts, _ := newTestServer(t, Config{Token: "secret"})

	if code, _ := call(t, "POST", ts.URL+"/api/v1/jobs", "", `{"kind":"email.send"}`); code != http.StatusUnauthorized {
		t.Fatalf("enqueue without a token: status %d, want 401", code)
	}
	if code, _ := call(t, "POST", ts.URL+"/api/v1/jobs", "wrong", `{"kind":"email.send"}`); code != http.StatusUnauthorized {
		t.Fatalf("enqueue with a wrong token: status %d, want 401", code)
	}
	if code, out := call(t, "POST", ts.URL+"/api/v1/jobs", "secret", `{"kind":"bad kind!"}`); code != http.StatusBadRequest {
		t.Fatalf("invalid kind: status %d (%v), want 400", code, out)
	}
	if code, _ := call(t, "POST", ts.URL+"/api/v1/jobs", "secret", `{"kind":"x","surprise":1}`); code != http.StatusBadRequest {
		t.Fatalf("unknown field: status %d, want 400", code)
	}

	body := `{"kind":"email.send","args":{"to":"a@example.com"},"delay_seconds":60,"idempotency_key":"welcome-1"}`
	code, job := call(t, "POST", ts.URL+"/api/v1/jobs", "secret", body)
	if code != http.StatusCreated || job["state"] != "scheduled" {
		t.Fatalf("enqueue: status %d, job %v", code, job)
	}
	id := int64(job["id"].(float64))
	if code, again := call(t, "POST", ts.URL+"/api/v1/jobs", "secret", body); code != http.StatusOK || int64(again["id"].(float64)) != id {
		t.Fatalf("repeat with the same key: status %d, job %v; want 200 and the same job", code, again)
	}
	if code, _ := call(t, "POST", ts.URL+"/api/v1/jobs", "secret", `{"kind":"email.send","args":{"to":"b@example.com"},"idempotency_key":"welcome-1"}`); code != http.StatusConflict {
		t.Fatalf("same key, different job: status %d, want 409", code)
	}

	jobURL := ts.URL + "/api/v1/jobs/" + itoa(id)
	code, detail := call(t, "GET", jobURL, "", "")
	if code != http.StatusOK || len(detail["events"].([]any)) != 1 {
		t.Fatalf("get job: status %d, %v", code, detail)
	}
	if code, _ := call(t, "POST", jobURL+"/cancel", "secret", ""); code != http.StatusOK {
		t.Fatalf("cancel: status %d", code)
	}
	if code, _ := call(t, "POST", jobURL+"/cancel", "secret", ""); code != http.StatusConflict {
		t.Fatalf("cancel twice: status %d, want 409", code)
	}
	if code, out := call(t, "POST", jobURL+"/retry", "secret", ""); code != http.StatusOK || out["state"] != "available" {
		t.Fatalf("retry: status %d, %v", code, out)
	}
	if code, _ := call(t, "DELETE", jobURL, "secret", ""); code != http.StatusConflict {
		t.Fatalf("delete an unfinished job: status %d, want 409", code)
	}
	if code, _ := call(t, "GET", ts.URL+"/api/v1/jobs/999999", "", ""); code != http.StatusNotFound {
		t.Fatalf("missing job: status %d, want 404", code)
	}
	if code, out := call(t, "GET", ts.URL+"/api/v1/jobs?state=ready", "", ""); code != http.StatusOK || len(out["jobs"].([]any)) != 1 {
		t.Fatalf("list ready jobs: status %d, %v", code, out)
	}
}

func TestCrossSiteRequestsAreRejected(t *testing.T) {
	ts, _ := newTestServer(t, Config{})
	code, _ := call(t, "POST", ts.URL+"/api/v1/jobs", "", `{"kind":"x"}`, "Sec-Fetch-Site", "cross-site")
	if code != http.StatusForbidden {
		t.Fatalf("cross-site POST: status %d, want 403", code)
	}
	if code, _ := call(t, "POST", ts.URL+"/api/v1/jobs", "", `{"kind":"x"}`, "Sec-Fetch-Site", "same-origin"); code != http.StatusCreated {
		t.Fatalf("same-origin POST: status %d, want 201", code)
	}
}

func TestSchedulesAPI(t *testing.T) {
	ts, _ := newTestServer(t, Config{})
	if code, out := call(t, "PUT", ts.URL+"/api/v1/schedules/nightly", "", `{"spec":"not a spec","kind":"x"}`); code != http.StatusBadRequest {
		t.Fatalf("bad spec: status %d %v", code, out)
	}
	if code, out := call(t, "PUT", ts.URL+"/api/v1/schedules/nightly", "", `{"spec":"0 3 * * *","timezone":"Europe/London","kind":"report"}`); code != http.StatusOK || out["enabled"] != true {
		t.Fatalf("create schedule: status %d %v", code, out)
	}
	if code, out := call(t, "POST", ts.URL+"/api/v1/schedules/nightly/pause", "", ""); code != http.StatusOK || out["enabled"] != false {
		t.Fatalf("pause: status %d %v", code, out)
	}
	if code, _ := call(t, "DELETE", ts.URL+"/api/v1/schedules/nightly", "", ""); code != http.StatusNoContent {
		t.Fatalf("delete: status %d", code)
	}
}

func TestDashboardFeed(t *testing.T) {
	ts, s := newTestServer(t, Config{Demo: true})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(ts.URL, "http")+"/api/v1/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	conn.SetReadLimit(4 << 20)
	read := func() snapshot {
		t.Helper()
		_, data, err := conn.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var snap snapshot
		if err := json.Unmarshal(data, &snap); err != nil {
			t.Fatal(err)
		}
		return snap
	}
	first := read()
	if first.Type != "snapshot" || !first.Demo || len(first.Throughput) != 60 || first.Guarantees == nil {
		t.Fatalf("unexpected first snapshot: %+v", first)
	}

	// An enqueue is pushed without waiting for the next periodic refresh.
	if _, err := demo.EnqueueTransfers(ctx, s.client, 3, time.Second, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	for {
		snap := read()
		if snap.Stats.Ready == 3 && snap.Guarantees.Transfers == 3 && len(snap.Jobs["ready"]) == 3 && len(snap.Notable) == 0 {
			break
		}
	}
}

func TestStaticAndHeaders(t *testing.T) {
	ts, _ := newTestServer(t, Config{})
	for _, path := range []string{"/", "/app.js", "/style.css"} {
		res, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			t.Fatalf("%s: status %d", path, res.StatusCode)
		}
		if csp := res.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'self'") {
			t.Fatalf("%s: missing CSP, got %q", path, csp)
		}
	}
	res, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if !strings.Contains(string(body), `baton_jobs{state="ready"} 0`) {
		t.Fatalf("metrics missing job gauge:\n%s", body)
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
