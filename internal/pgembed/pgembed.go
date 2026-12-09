// Package pgembed runs a throwaway PostgreSQL server for the demo and tests.
//
// The first start downloads PostgreSQL for this platform from Maven Central
// (about 70 MB, checked against its published SHA-256) into
// ~/.embedded-postgres-go and unpacks it once next to the download.
package pgembed

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
)

// Version is the PostgreSQL release that is downloaded.
const Version = "18.7.0"

// Server is a running PostgreSQL instance.
type Server struct {
	URL  string // connection string for the "baton" database
	Port int
	db   *embeddedpostgres.EmbeddedPostgres
	temp string // data directory created by Start, removed by Stop
}

// Options tunes a server. Zero values are fine.
type Options struct {
	Dir       string            // data and runtime files; default a new temporary directory
	Log       io.Writer         // PostgreSQL's own log; default discarded
	Port      int               // default: a free port
	Parameter map[string]string // extra server settings
}

// Start runs a server and returns once it accepts connections.
func Start(opts Options) (*Server, error) {
	temp := ""
	if opts.Dir == "" {
		dir, err := os.MkdirTemp("", "baton-pg-")
		if err != nil {
			return nil, err
		}
		opts.Dir, temp = dir, dir
	}
	if opts.Log == nil {
		opts.Log = io.Discard
	}
	if opts.Port == 0 {
		port, err := freePort()
		if err != nil {
			return nil, err
		}
		opts.Port = port
	}
	cache, err := cacheDir()
	if err != nil {
		return nil, err
	}
	params := map[string]string{"max_connections": "300"}
	for k, v := range opts.Parameter {
		params[k] = v
	}

	// Unpack the binaries once per machine. Parallel test processes take a
	// file lock, and a missing marker means an earlier unpack did not finish.
	binaries := filepath.Join(cache, "postgres-"+Version)
	ready := filepath.Join(binaries, ".ready")
	unlock := func() {}
	if _, err := os.Stat(ready); err != nil {
		if unlock, err = lockFile(binaries + ".lock"); err != nil {
			return nil, err
		}
		if _, err := os.Stat(ready); err != nil {
			_ = os.RemoveAll(binaries)
		}
	}
	db := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.PostgresVersion(Version)).
		Port(uint32(opts.Port)).
		Database("baton").Username("baton").Password("baton").
		Locale("C").Encoding("UTF8").
		CachePath(cache).
		BinariesPath(binaries).
		RuntimePath(filepath.Join(opts.Dir, "runtime")).
		DataPath(filepath.Join(opts.Dir, "data")).
		StartParameters(params).
		StartTimeout(90 * time.Second).
		Logger(opts.Log))
	err = db.Start()
	if err == nil {
		_ = os.WriteFile(ready, nil, 0o644)
	}
	unlock()
	if err != nil {
		if temp != "" {
			_ = os.RemoveAll(temp)
		}
		return nil, fmt.Errorf("start embedded PostgreSQL %s: %w", Version, err)
	}
	return &Server{
		URL:  fmt.Sprintf("postgres://baton:baton@127.0.0.1:%d/baton?sslmode=disable", opts.Port),
		Port: opts.Port,
		db:   db,
		temp: temp,
	}, nil
}

// Stop shuts the server down. A data directory that Start created is removed.
func (s *Server) Stop() error {
	err := s.db.Stop()
	if s.temp != "" {
		if rmErr := os.RemoveAll(s.temp); err == nil {
			err = rmErr
		}
	}
	return err
}

func cacheDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	dir := filepath.Join(home, ".embedded-postgres-go")
	return dir, os.MkdirAll(dir, 0o755)
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}
