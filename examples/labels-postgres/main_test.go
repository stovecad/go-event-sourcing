package main

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	es "github.com/stovecad/go-event-sourcing"
)

func pgTest(t *testing.T) (context.Context, string) {
	t.Helper()
	dsn := os.Getenv("PG_URL")
	if dsn == "" {
		if os.Getenv("ES105_REQUIRE_PG") == "1" {
			t.Fatal("PG_URL required")
		}
		t.Skip("real disposable PostgreSQL 16 required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	return ctx, dsn
}

func TestPostgresExample(t *testing.T) {
	t.Parallel()
	ctx, dsn := pgTest(t)
	if err := run(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	t.Log(success)
}

func TestPostgresReceiptRollback(t *testing.T) {
	t.Parallel()
	ctx, dsn := pgTest(t)
	err := withFixture(ctx, dsn, func(f *fixture) error {
		store, root, committed, err := committedExample(ctx, f)
		if err != nil {
			return err
		}
		duplicate := meta
		duplicate.CommitID = "demo-duplicate-attempt"
		// Fault injection: same command ID after a successful CAS/append.
		// Receipt insertion fails; the entire second SQL tx must roll back.
		_, err = appendLabel(ctx, f, store, root, duplicate, "must-not-persist")
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" || pgErr.ConstraintName != "es_receipts_pkey" {
			t.Errorf("expected duplicate receipt error, got %v", err)
		}
		if root.Version() != 1 || len(root.PendingEvents()) != 1 {
			t.Error("failed transaction acknowledged pending events")
		}
		// Discard this private root; verify durable state from another connection.
		return verify(ctx, f, store, committed)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPostgresStaleCAS(t *testing.T) {
	t.Parallel()
	ctx, dsn := pgTest(t)
	err := withFixture(ctx, dsn, func(f *fixture) error {
		store, _, committed, err := committedExample(ctx, f)
		if err != nil {
			return err
		}
		stale, err := newRoot(store.Registry)
		if err != nil {
			return err
		}
		other := meta
		other.CommitID = "demo-stale-commit"
		other.CommandID = "demo-stale-command"
		if _, err := appendLabel(ctx, f, store, stale, other, "must-not-persist"); !errors.Is(err, es.ErrVersionConflict) {
			t.Errorf("expected stale CAS conflict, got %v", err)
		}
		if stale.Version() != 0 || len(stale.PendingEvents()) != 1 {
			t.Error("stale transaction acknowledged pending events")
		}
		return verify(ctx, f, store, committed)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestFixtureConfigRejectsUnsafeTargets(t *testing.T) {
	t.Setenv("ES105_DISPOSABLE_ONLY", "0")
	valid := "postgresql://es105:demo@127.0.0.1:55432/es105_test?sslmode=disable"
	if _, err := fixtureConfig(valid); err == nil {
		t.Fatal("missing disposable flag accepted")
	}
	t.Setenv("ES105_DISPOSABLE_ONLY", "1")
	for _, dsn := range []string{
		"",
		"postgresql://es105:demo@192.0.2.1/es105_test?sslmode=disable",
		"postgresql://es105:demo@127.0.0.1/production?sslmode=disable",
		"postgresql://other:demo@127.0.0.1/es105_test?sslmode=disable",
		"postgresql://es105:demo@127.0.0.1,192.0.2.1/es105_test?sslmode=disable",
	} {
		if _, err := fixtureConfig(dsn); err == nil {
			t.Error("unsafe configuration accepted")
		}
	}
	if _, err := fixtureConfig(valid); err != nil {
		t.Fatal(err)
	}
}
