// Package pgtest provides a guarded, disposable PostgreSQL 16 test fixture.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
)

var migrations = []string{
	"0001_init.sql", "0002_snapshots.sql", "0003_projection_generations.sql",
	"0004_reactors.sql", "0005_reactor_seed_scan.sql", "0006_reactor_inflight_lease_idx.sql",
	"0007_reactor_seed_pass_ceiling.sql", "0008_integration_events.sql",
	"0009_durable_timers.sql", "0010_inbox_receipts.sql",
}

// Drop only known tables in reverse dependency order; owned identity
// sequences/indexes follow their tables. Unknown objects are not adopted.
var tables = []string{
	"es_inbox_receipts", "es_timers", "es_integration_events",
	"es_reactor_seed_cursors", "es_reactor_deliveries", "es_projection_active_generations",
	"es_snapshots", "es_checkpoints", "es_receipts", "es_outbox", "es_stored_events", "es_stream_heads",
}

var errGuard = errors.New("pgtest: unsafe fixture connection")
var errDrain = errors.New("pgtest: pool drain deadline")
var errOwner = errors.New("pgtest: ownership refused")
var errSessions = errors.New("pgtest: live sessions refused")
var errRestricted = errors.New("pgtest: restricted cleanup failed")
var errSetup = errors.New("pgtest: setup failed")
var errUnknown = errors.New("pgtest: setup commit outcome unknown")

type fixture struct {
	cfg             *pgx.ConnConfig
	raw             string
	marker          string
	pool            *pgxpool.Pool
	commitAttempted bool
	setupClosed     bool
}

func token() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func config(dsn, consent string) (*pgx.ConnConfig, error) {
	if dsn == "" || consent != "1" {
		return nil, errGuard
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errGuard
	}
	loopback := func(host string) bool {
		ip := net.ParseIP(host)
		return host == "localhost" || ip != nil && ip.IsLoopback()
	}
	if !loopback(cfg.Host) || cfg.Database != "es105_test" || cfg.User != "es105" || len(cfg.RuntimeParams) != 0 {
		return nil, errGuard
	}
	for _, fb := range cfg.Fallbacks {
		if !loopback(fb.Host) {
			return nil, errGuard
		}
	}
	cfg.ConnectTimeout = 3 * time.Second
	// Avoid DNS-dependent selection for localhost; all paths must be loopback.
	cfg.LookupFunc = func(_ context.Context, host string) ([]string, error) {
		if host == "localhost" {
			return []string{"127.0.0.1", "::1"}, nil
		}
		if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
			return []string{host}, nil
		}
		return nil, errGuard
	}
	return cfg, nil
}

func newFixture(cfg *pgx.ConnConfig) (*fixture, error) {
	id, err := token()
	if err != nil {
		return nil, errSetup
	}
	owner, err := token()
	if err != nil {
		return nil, errSetup
	}
	return &fixture{cfg: cfg, raw: "es_pgtest_" + id, marker: "es_pgtest_owned:" + owner, setupClosed: true}, nil
}

func (f *fixture) schema() string { return pgx.Identifier{f.raw}.Sanitize() }
func (f *fixture) path() string   { return f.schema() + ", pg_catalog" }

func (f *fixture) connConfig(path string) *pgx.ConnConfig {
	cfg := f.cfg.Copy()
	cfg.RuntimeParams = map[string]string{
		"search_path":       path,
		"application_name":  f.raw,
		"statement_timeout": "5000",
		"lock_timeout":      "2000",
	}
	return cfg
}

func (f *fixture) guard(c context.Context, conn *pgx.Conn, path string) error {
	var db, role, session, actual, schema, app string
	var major int
	err := conn.QueryRow(c, "SELECT current_database(), current_user, session_user, current_setting('search_path'), current_schema(), current_setting('application_name'), current_setting('server_version_num')::int/10000").Scan(&db, &role, &session, &actual, &schema, &app, &major)
	peer, ok := conn.PgConn().Conn().RemoteAddr().(*net.TCPAddr)
	wantSchema := "pg_catalog"
	if path == f.path() {
		wantSchema = f.raw
	}
	if err != nil || db != "es105_test" || role != "es105" || session != "es105" || major != 16 || !ok || !peer.IP.IsLoopback() || actual != path || schema != wantSchema || app != f.raw {
		return errGuard
	}
	if path == f.path() {
		if err := f.owner(c, conn); err != nil {
			return err
		}
	}
	return nil
}

type queryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (f *fixture) owner(c context.Context, q queryer) error {
	var role, marker string
	err := q.QueryRow(c, "SELECT r.rolname, COALESCE(obj_description(n.oid,'pg_namespace'),'') FROM pg_namespace n JOIN pg_roles r ON r.oid=n.nspowner WHERE n.nspname=$1", f.raw).Scan(&role, &marker)
	if errors.Is(err, pgx.ErrNoRows) {
		return pgx.ErrNoRows
	}
	if err != nil || role != "es105" || marker != f.marker {
		return errOwner
	}
	return nil
}

func (f *fixture) admin(c context.Context) (*pgx.Conn, error) {
	conn, err := pgx.ConnectConfig(c, f.connConfig("pg_catalog"))
	if err != nil {
		return nil, errGuard
	}
	if f.guard(c, conn, "pg_catalog") != nil {
		_ = conn.Close(c)
		return nil, errGuard
	}
	return conn, nil
}

func closeConn(conn *pgx.Conn) error {
	c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return conn.Close(c)
}

func rollback(tx pgx.Tx) {
	c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = tx.Rollback(c)
}

// commit is an internal test seam for physical COMMIT followed by lost ACK.
func (f *fixture) setup(c context.Context, commit func(context.Context, pgx.Tx) error) (result error) {
	conn, err := f.admin(c)
	if err != nil {
		return err
	}
	f.setupClosed = false
	defer func() {
		if closeConn(conn) != nil {
			result = errSetup
		} else {
			f.setupClosed = true
		}
	}()
	tx, err := conn.Begin(c)
	if err != nil {
		return errSetup
	}
	defer rollback(tx)
	if _, err := tx.Exec(c, "CREATE SCHEMA "+f.schema()); err != nil {
		return errSetup // collision/rollback: never adopt an existing schema
	}
	// Marker is independent random hex, generated by this fixture.
	if _, err := tx.Exec(c, "COMMENT ON SCHEMA "+f.schema()+" IS '"+f.marker+"'; SET LOCAL search_path TO "+f.path()); err != nil {
		return errSetup
	}
	for _, name := range migrations {
		b, err := es.MigrationSQL(name)
		if err != nil {
			return errSetup
		}
		if _, err := tx.Exec(c, string(b)); err != nil {
			return errSetup
		}
	}
	f.commitAttempted = true
	if commit == nil {
		commit = func(c context.Context, tx pgx.Tx) error { return tx.Commit(c) }
	}
	if err := commit(c, tx); err != nil {
		return errUnknown
	}
	return nil
}

func (f *fixture) openPool(c context.Context) error {
	// Parse only a fixed DSN for pool defaults; replace ConnConfig with the
	// guarded copy, never inherit untrusted pool_ options.
	cfg, err := pgxpool.ParseConfig("postgresql://es105@127.0.0.1/es105_test?sslmode=disable")
	if err != nil {
		return errSetup
	}
	cfg.ConnConfig = f.connConfig(f.path())
	cfg.MaxConns = 4
	cfg.MinConns = 0
	cfg.AfterConnect = func(c context.Context, conn *pgx.Conn) error { return f.guard(c, conn, f.path()) }
	f.pool, err = pgxpool.NewWithConfig(c, cfg)
	if err != nil {
		return errSetup
	}
	if err := f.pool.Ping(c); err != nil {
		return errGuard
	}
	return nil
}

func (f *fixture) drop(c context.Context) error {
	conn, err := f.admin(c)
	if err != nil {
		return err
	}
	defer closeConn(conn)
	tx, err := conn.Begin(c)
	if err != nil {
		return errRestricted
	}
	defer rollback(tx)
	if err := f.owner(c, tx); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // absent after rolled back setup
		}
		return err
	}
	var n int
	if err := tx.QueryRow(c, "SELECT count(*) FROM pg_stat_activity WHERE application_name=$1 AND pid<>pg_backend_pid()", f.raw).Scan(&n); err != nil || n != 0 {
		return errSessions
	}
	for _, name := range tables {
		if _, err := tx.Exec(c, "DROP TABLE "+pgx.Identifier{f.raw, name}.Sanitize()+" RESTRICT"); err != nil {
			return errRestricted
		}
	}
	if _, err := tx.Exec(c, "DROP FUNCTION "+pgx.Identifier{f.raw, "es_inbox_require_complete"}.Sanitize()+"() RESTRICT"); err != nil {
		return errRestricted
	}
	if _, err := tx.Exec(c, "DROP SCHEMA "+f.schema()+" RESTRICT"); err != nil {
		return errRestricted
	}
	if err := tx.Commit(c); err != nil {
		return errRestricted
	}
	return nil
}

func startClose(p *pgxpool.Pool) <-chan struct{} {
	done := make(chan struct{})
	go func() { p.Close(); close(done) }()
	return done
}

func waitClose(c context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-c.Done():
		return errDrain
	}
}

func (f *fixture) cleanup() error {
	// One cumulative caller deadline for Close wait and admin DDL. A close
	// goroutine can remain blocked; do not attempt DDL on timeout.
	c, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if f.pool != nil {
		drain, cancelDrain := context.WithTimeout(c, 3*time.Second)
		err := waitClose(drain, startClose(f.pool))
		cancelDrain()
		if err != nil {
			return err
		}
	}
	if !f.setupClosed {
		return errSetup
	}
	if !f.commitAttempted {
		return nil
	}
	return f.drop(c)
}

// Open returns an actual fixture-owned pool in a unique schema containing
// all ten migrations. Requires a dedicated disposable local PG16 instance,
// PG_URL and ES105_DISPOSABLE_ONLY=1. Missing PG_URL skips only if
// ES105_REQUIRE_PG!=1; all unsafe/nonempty invalid configurations fail.
//
// Do not Close the pool, mutate connection settings or move resources out
// of the test. Join workers and release all resources before cleanup.
// Application DDL must be removed by a later registered, bounded t.Cleanup.
// A drain timeout fails the test and retains the schema; it does not cancel
// Close or reclaim resources. Use a process-wide test timeout and discard
// the disposable instance if cleanup fails. Not a production DB helper.
func Open(t testing.TB) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("PG_URL")
	if dsn == "" && os.Getenv("ES105_REQUIRE_PG") != "1" {
		t.Skip("pgtest: disposable PostgreSQL 16 required")
	}
	cfg, err := config(dsn, os.Getenv("ES105_DISPOSABLE_ONLY"))
	if err != nil {
		t.Fatal("pgtest: invalid or missing disposable configuration")
	}
	f, err := newFixture(cfg)
	if err != nil {
		t.Fatal("pgtest: fixture identity failed")
	}
	t.Cleanup(func() {
		if err := f.cleanup(); err != nil {
			t.Errorf("pgtest: fixture teardown failed; retain/discard disposable instance; schema=%s: %s", f.raw, err)
		}
	})
	c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := f.setup(c, nil); err != nil {
		t.Fatal("pgtest: fixture setup failed")
	}
	if err := f.openPool(c); err != nil {
		t.Fatal("pgtest: pool setup failed")
	}
	return f.pool
}
