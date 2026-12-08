// Package pgtest provides disposable PostgreSQL 16 fixtures for external tests.
// It does not provision databases or replace application transaction ownership.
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

const (
	setupLimit   = 10 * time.Second
	drainLimit   = 3 * time.Second
	cleanupLimit = 10 * time.Second
	maxConns     = 4
)

var migrationNames = [...]string{
	"0001_init.sql", "0002_snapshots.sql", "0003_projection_generations.sql",
	"0004_reactors.sql", "0005_reactor_seed_scan.sql", "0006_reactor_inflight_lease_idx.sql",
	"0007_reactor_seed_pass_ceiling.sql",
}

var tables = [...]string{
	"es_reactor_deliveries", "es_reactor_seed_cursors", "es_snapshots",
	"es_projection_active_generations", "es_checkpoints", "es_receipts",
	"es_outbox", "es_stored_events", "es_stream_heads",
}

var errDrain = errors.New("pgtest: fixture pool drain deadline")

type fixture struct {
	config      *pgx.ConnConfig
	name        string
	marker      string
	pool        *pgxpool.Pool
	mayOwn      bool
	allowAbsent bool
	setupClosed bool
}

func loopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}

func checkedConfig(dsn, consent string) (*pgxpool.Config, error) {
	if dsn == "" || consent != "1" {
		return nil, errors.New("pgtest: explicit disposable PG_URL and consent required")
	}
	// Parse the connection form too: reject caller-provided runtime parameters,
	// including pool options interpreted as PostgreSQL settings.
	conn, err := pgx.ParseConfig(dsn)
	if err != nil || len(conn.RuntimeParams) != 0 {
		return nil, errors.New("pgtest: invalid fixture configuration or runtime parameters")
	}
	if !loopback(conn.Host) || conn.Database != "es105_test" || conn.User != "es105" {
		return nil, errors.New("pgtest: unsafe fixture target")
	}
	for _, fb := range conn.Fallbacks {
		if !loopback(fb.Host) {
			return nil, errors.New("pgtest: unsafe fixture fallback")
		}
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("pgtest: invalid pool configuration")
	}
	conn.ConnectTimeout = 3 * time.Second
	cfg.ConnConfig = conn
	cfg.MaxConns = maxConns
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	return cfg, nil
}

func newFixture(cfg *pgx.ConnConfig) (*fixture, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, errors.New("pgtest: fixture ID generation failed")
	}
	id := hex.EncodeToString(nonce[:])
	return &fixture{config: cfg.Copy(), name: "es_pgtest_" + id, marker: "es_pgtest_owned:" + id}, nil
}

func (f *fixture) schema() string {
	return pgx.Identifier{f.name}.Sanitize()
}

func (f *fixture) connectionConfig(path string) *pgx.ConnConfig {
	cfg := f.config.Copy()
	cfg.RuntimeParams = map[string]string{
		"search_path":       path,
		"application_name":  f.name,
		"statement_timeout": "3000",
		"lock_timeout":      "1500",
	}
	return cfg
}

func guard(ctx context.Context, conn *pgx.Conn, path, name string) error {
	var db, role, session, actual, app string
	var major int
	err := conn.QueryRow(ctx, "SELECT pg_catalog.current_database(),current_user,session_user,pg_catalog.current_setting('search_path'),pg_catalog.current_setting('server_version_num')::int/10000,pg_catalog.current_setting('application_name')").Scan(&db, &role, &session, &actual, &major, &app)
	peer, ok := conn.PgConn().Conn().RemoteAddr().(*net.TCPAddr)
	if err != nil || db != "es105_test" || role != "es105" || session != "es105" || major != 16 || !ok || !peer.IP.IsLoopback() || actual != path || app != name {
		return errors.New("pgtest: fixture connection guard failed")
	}
	return nil
}

func closeConn(conn *pgx.Conn) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := conn.Close(ctx); err != nil {
		return errors.New("pgtest: connection close failed")
	}
	return nil
}

func rollback(tx pgx.Tx) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		return errors.New("pgtest: rollback failed")
	}
	return nil
}

func (f *fixture) admin(ctx context.Context) (*pgx.Conn, error) {
	conn, err := pgx.ConnectConfig(ctx, f.connectionConfig("pg_catalog"))
	if err != nil {
		return nil, errors.New("pgtest: admin connect failed")
	}
	if err := guard(ctx, conn, "pg_catalog", f.name); err != nil {
		_ = closeConn(conn)
		return nil, err
	}
	return conn, nil
}

// setup marks eligibility only after every DDL operation succeeds, immediately
// before physical COMMIT. A known CREATE collision never grants ownership.
// loseResponse is a private test seam, not a public transaction wrapper.
func (f *fixture) setup(ctx context.Context, loseResponse, abort bool) (err error) {
	conn, err := f.admin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		closeErr := closeConn(conn)
		f.setupClosed = closeErr == nil
		err = errors.Join(err, closeErr)
	}()
	tx, err := conn.Begin(ctx)
	if err != nil {
		return errors.New("pgtest: setup begin failed")
	}
	defer func() { err = errors.Join(err, rollback(tx)) }()
	schema := f.schema()
	if _, err := tx.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		return errors.New("pgtest: create schema failed")
	}
	// marker is generated hexadecimal text, not external input.
	if _, err := tx.Exec(ctx, "COMMENT ON SCHEMA "+schema+" IS '"+f.marker+"'"); err != nil {
		return errors.New("pgtest: mark schema failed")
	}
	if _, err := tx.Exec(ctx, "SET LOCAL search_path TO "+schema+", pg_catalog"); err != nil {
		return errors.New("pgtest: setup path failed")
	}
	for _, name := range migrationNames {
		sql, err := es.MigrationSQL(name)
		if err != nil {
			return errors.New("pgtest: migration inventory failed")
		}
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			return errors.New("pgtest: migration failed: " + name)
		}
	}
	if abort {
		return errors.New("pgtest: synthetic setup rollback")
	}
	f.mayOwn = true
	f.allowAbsent = true
	if err := tx.Commit(ctx); err != nil {
		if errors.Is(err, pgx.ErrTxCommitRollback) {
			f.mayOwn = false
		}
		return errors.New("pgtest: setup commit not confirmed")
	}
	if loseResponse {
		return errors.New("pgtest: synthetic setup commit response loss")
	}
	f.allowAbsent = false
	return nil
}

func (f *fixture) owned(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) (bool, error) {
	var role, marker string
	err := q.QueryRow(ctx, "SELECT r.rolname,COALESCE(pg_catalog.obj_description(n.oid,'pg_namespace'),'') FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_roles r ON r.oid=n.nspowner WHERE n.nspname=$1", f.name).Scan(&role, &marker)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil || role != "es105" || marker != f.marker {
		return false, errors.New("pgtest: cleanup refused: ownership")
	}
	return true, nil
}

func (f *fixture) drop(ctx context.Context) (err error) {
	conn, err := f.admin(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, closeConn(conn)) }()
	tx, err := conn.Begin(ctx)
	if err != nil {
		return errors.New("pgtest: cleanup begin failed")
	}
	defer func() { err = errors.Join(err, rollback(tx)) }()
	owned, err := f.owned(ctx, tx)
	if err != nil {
		return err
	}
	if !owned {
		if f.allowAbsent {
			return nil
		}
		return errors.New("pgtest: owned schema unexpectedly absent")
	}
	var n int
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE application_name=$1 AND pid<>pg_catalog.pg_backend_pid()", f.name).Scan(&n); err != nil || n != 0 {
		return errors.New("pgtest: cleanup refused: live fixture sessions")
	}
	for _, table := range tables {
		if _, err := tx.Exec(ctx, "DROP TABLE "+f.schema()+"."+pgx.Identifier{table}.Sanitize()+" RESTRICT"); err != nil {
			return errors.New("pgtest: cleanup restricted")
		}
	}
	if _, err := tx.Exec(ctx, "DROP SCHEMA "+f.schema()+" RESTRICT"); err != nil {
		return errors.New("pgtest: cleanup restricted")
	}
	if err := tx.Commit(ctx); err != nil {
		return errors.New("pgtest: cleanup commit uncertain")
	}
	return nil
}

// waitClose bounds the caller, not the blocking pgxpool.Close method.
func waitClose(pool *pgxpool.Pool, limit time.Duration) error {
	done := make(chan struct{})
	go func() {
		pool.Close()
		close(done)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return errDrain
	}
}

func (f *fixture) cleanup(t testing.TB) {
	t.Helper()
	if f.pool != nil {
		if err := waitClose(f.pool, drainLimit); err != nil {
			t.Errorf("pgtest: pool drain deadline; retain schema %s; discard disposable database", f.name)
			return
		}
	}
	if !f.mayOwn {
		return
	}
	if !f.setupClosed {
		t.Errorf("pgtest: setup connection close unconfirmed; retain schema %s", f.name)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), cleanupLimit)
	defer cancel()
	if err := f.drop(ctx); err != nil {
		t.Errorf("%s; retain schema %s; discard disposable database", err, f.name)
	}
}

// Open returns a fixture-owned real pool. It skips only when PG_URL is absent
// and ES105_REQUIRE_PG is not 1. A nonempty unsafe configuration fails closed.
// The caller must stop and join workers, close rows and return all connections
// before cleanup. Register application-owned RESTRICT cleanup after Open.
// Do not close the pool, change its configuration, or use a shared database.
// A drain timeout fails the test and leaves the schema for disposable-instance
// cleanup; it does not cancel Close or reclaim resources from the caller.
func Open(t testing.TB) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("PG_URL")
	if dsn == "" && os.Getenv("ES105_REQUIRE_PG") != "1" {
		t.Skip("pgtest: real disposable PostgreSQL 16 required")
	}
	cfg, err := checkedConfig(dsn, os.Getenv("ES105_DISPOSABLE_ONLY"))
	if err != nil {
		t.Fatal(err)
	}
	f, err := newFixture(cfg.ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.cleanup(t) })
	ctx, cancel := context.WithTimeout(context.Background(), setupLimit)
	defer cancel()
	if err := f.setup(ctx, false, false); err != nil {
		t.Fatalf("%s; fixture %s", err, f.name)
	}
	path := f.schema() + ", pg_catalog"
	cfg.ConnConfig = f.connectionConfig(path)
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if err := guard(ctx, conn, path, f.name); err != nil {
			return err
		}
		owned, err := f.owned(ctx, conn)
		if err != nil || !owned {
			return errors.New("pgtest: fixture ownership guard failed")
		}
		return nil
	}
	f.pool, err = pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("pgtest: pool creation failed; fixture %s", f.name)
	}
	if err := f.pool.Ping(ctx); err != nil {
		t.Fatalf("pgtest: pool guard failed; fixture %s", f.name)
	}
	return f.pool
}
