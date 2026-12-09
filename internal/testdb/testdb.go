// Package testdb gives each test its own migrated PostgreSQL database.
//
// By default a package's tests share one embedded server. Set
// BATON_TEST_DATABASE_URL to a server where the user may create databases to
// use that instead, as CI does.
package testdb

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vhmkalinga/baton/internal/pgembed"
)

var (
	adminURL string
	template string
	counter  atomic.Int64
)

// Main starts or connects to PostgreSQL, builds a migrated template database
// with migrate, runs the tests and cleans up.
func Main(m *testing.M, migrate func(context.Context, *pgxpool.Pool) error) int {
	ctx := context.Background()
	adminURL = os.Getenv("BATON_TEST_DATABASE_URL")
	if adminURL == "" {
		srv, err := pgembed.Start(pgembed.Options{Parameter: map[string]string{
			"fsync": "off", "synchronous_commit": "off", "full_page_writes": "off",
		}})
		if err != nil {
			fmt.Fprintln(os.Stderr, "testdb:", err)
			return 1
		}
		defer srv.Stop()
		adminURL = srv.URL
	}

	template = fmt.Sprintf("baton_template_%d", os.Getpid())
	if err := exec(ctx, "CREATE DATABASE "+template); err != nil {
		fmt.Fprintln(os.Stderr, "testdb: create template:", err)
		return 1
	}
	defer exec(ctx, "DROP DATABASE IF EXISTS "+template+" WITH (FORCE)")
	pool, err := pgxpool.New(ctx, withDatabase(adminURL, template))
	if err != nil {
		fmt.Fprintln(os.Stderr, "testdb:", err)
		return 1
	}
	err = migrate(ctx, pool)
	pool.Close()
	if err != nil {
		fmt.Fprintln(os.Stderr, "testdb: migrate:", err)
		return 1
	}
	return m.Run()
}

// URL returns a connection string for a fresh database copied from the
// migrated template. The database is dropped when the test ends.
func URL(t testing.TB) string {
	t.Helper()
	if template == "" {
		t.Fatal("testdb: call testdb.Main from TestMain")
	}
	name := fmt.Sprintf("baton_test_%d_%d", os.Getpid(), counter.Add(1))
	ctx := context.Background()
	if err := exec(ctx, fmt.Sprintf("CREATE DATABASE %s TEMPLATE %s", name, template)); err != nil {
		t.Fatalf("testdb: %v", err)
	}
	t.Cleanup(func() { _ = exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)") })
	return withDatabase(adminURL, name)
}

// New returns a pool for a fresh database; see URL.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(URL(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 40
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func exec(ctx context.Context, sql string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, sql)
	return err
}

// withDatabase swaps the database name in a postgres:// URL.
func withDatabase(raw, name string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	u.Path = "/" + name
	return u.String()
}
