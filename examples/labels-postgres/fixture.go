package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	es "github.com/stovecad/go-event-sourcing"
)

type fixture struct {
	conn   *pgx.Conn
	schema string
}

func loopback(host string) bool {
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

// Reject unsafe configuration before connecting or executing any DDL.
func fixtureConfig(dsn string) (*pgx.ConnConfig, error) {
	if os.Getenv("ES105_DISPOSABLE_ONLY") != "1" || dsn == "" {
		return nil, errors.New("explicit disposable PG_URL and ES105_DISPOSABLE_ONLY=1 required")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid PG_URL")
	}
	if !loopback(cfg.Host) || cfg.Database != "es105_test" || cfg.User != "es105" {
		return nil, errors.New("requires loopback PostgreSQL database es105_test and role es105")
	}
	for _, fallback := range cfg.Fallbacks {
		if !loopback(fallback.Host) {
			return nil, errors.New("non-loopback fallback host")
		}
	}
	return cfg, nil
}

func rollback(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = tx.Rollback(ctx)
}

func closeConn(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = conn.Close(ctx)
}

func (f *fixture) begin(ctx context.Context, conn *pgx.Conn, opts pgx.TxOptions) (pgx.Tx, error) {
	tx, err := conn.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	// No public-schema fallback, no session-global search_path changes.
	if _, err := tx.Exec(ctx, "SET LOCAL search_path TO "+f.schema+", pg_catalog"); err != nil {
		rollback(tx)
		return nil, err
	}
	return tx, nil
}

func withFixture(ctx context.Context, dsn string, work func(*fixture) error) (err error) {
	cfg, err := fixtureConfig(dsn)
	if err != nil {
		return err
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer closeConn(conn)
	var database, role, sessionRole string
	var major int
	err = conn.QueryRow(ctx, `SELECT current_database(),current_user,session_user,current_setting('server_version_num')::int / 10000`).Scan(&database, &role, &sessionRole, &major)
	if err != nil {
		return err
	}
	if database != "es105_test" || role != "es105" || sessionRole != "es105" || major != 16 {
		return errors.New("connected server is not the expected disposable PostgreSQL 16 fixture")
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	f := &fixture{conn: conn, schema: pgx.Identifier{fmt.Sprintf("es_dx_%x", nonce)}.Sanitize()}
	if err := f.migrate(ctx); err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err = errors.Join(err, f.drop(cleanup))
	}()
	return work(f)
}

func (f *fixture) migrate(ctx context.Context) error {
	tx, err := f.conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	// No IF NOT EXISTS: never claim a pre-existing schema.
	if _, err := tx.Exec(ctx, "CREATE SCHEMA "+f.schema); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "SET LOCAL search_path TO "+f.schema+", pg_catalog"); err != nil {
		return err
	}
	// Explicit fixture-only migration runner, all nine exact embedded SQL files
	// in order. Real applications own durable migration version tracking.
	for _, name := range []string{
		"0001_init.sql", "0002_snapshots.sql", "0003_projection_generations.sql",
		"0004_reactors.sql", "0005_reactor_seed_scan.sql", "0006_reactor_inflight_lease_idx.sql",
		"0007_reactor_seed_pass_ceiling.sql", "0008_integration_events.sql",
		"0009_durable_timers.sql",
	} {
		sql, err := es.MigrationSQL(name)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			return fmt.Errorf("apply %s: %w", name, err)
		}
	}
	return tx.Commit(ctx)
}

func (f *fixture) drop(ctx context.Context) error {
	tx, err := f.conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	// Explicit qualified fixture tables only; RESTRICT prevents deleting
	// unrelated dependent objects. Never DROP CASCADE or truncate public.
	tables := []string{
		"es_timers", "es_integration_events", "es_reactor_deliveries", "es_reactor_seed_cursors", "es_snapshots",
		"es_projection_active_generations", "es_checkpoints", "es_receipts",
		"es_outbox", "es_stored_events", "es_stream_heads",
	}
	for _, table := range tables {
		if _, err := tx.Exec(ctx, "DROP TABLE "+f.schema+"."+table+" RESTRICT"); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, "DROP SCHEMA "+f.schema+" RESTRICT"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
