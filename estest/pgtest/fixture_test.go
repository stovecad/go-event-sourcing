package pgtest

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/puddle/v2"
)

const safeDSN = "postgresql://es105@127.0.0.1/es105_test?sslmode=disable"

func TestConfigRejectsUnsafe(t *testing.T) {
	for _, tc := range []struct {
		name    string
		dsn     string
		consent string
	}{
		{"missing", "", "1"},
		{"consent", safeDSN, "0"},
		{"remote", "postgresql://es105@example.invalid/es105_test", "1"},
		{"fallback", "host=127.0.0.1,example.invalid user=es105 dbname=es105_test sslmode=disable", "1"},
		{"database", "postgresql://es105@127.0.0.1/postgres", "1"},
		{"role", "postgresql://postgres@127.0.0.1/es105_test", "1"},
		{"path", safeDSN + "&search_path=public", "1"},
		{"runtime", safeDSN + "&role=postgres", "1"},
		{"pool", safeDSN + "&pool_max_conns=100", "1"},
		{"socket", "host=/tmp user=es105 dbname=es105_test", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := config(tc.dsn, tc.consent); !errors.Is(err, errGuard) {
				t.Fatal("unsafe config accepted")
			}
		})
	}
	if _, err := config(safeDSN, "1"); err != nil {
		t.Fatal("valid target rejected")
	}
}

func liveFixture(t *testing.T) (*fixture, context.Context) {
	t.Helper()
	if os.Getenv("PG_URL") == "" && os.Getenv("ES105_REQUIRE_PG") != "1" {
		t.Skip("disposable PG16 required")
	}
	cfg, err := config(os.Getenv("PG_URL"), os.Getenv("ES105_DISPOSABLE_ONLY"))
	if err != nil {
		t.Fatal("invalid fixture configuration")
	}
	f, err := newFixture(cfg)
	if err != nil {
		t.Fatal("fixture identity")
	}
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	t.Cleanup(func() {
		if err := f.cleanup(); err != nil {
			t.Errorf("cleanup failed: %s", f.raw)
		}
	})
	return f, c
}

func TestRealRefusalsAndSetupRecovery(t *testing.T) {
	f, c := liveFixture(t)
	if err := f.setup(c, func(context.Context, pgx.Tx) error { return errUnknown }); !errors.Is(err, errUnknown) {
		t.Fatal("known rollback control failed")
	}
	admin, err := f.admin(c)
	if err != nil {
		t.Fatal("admin connection")
	}
	if !errors.Is(f.owner(c, admin), pgx.ErrNoRows) {
		t.Fatal("rollback left schema")
	}
	if _, err := admin.Exec(c, "CREATE SCHEMA "+f.schema()); err != nil {
		t.Fatal("collision setup")
	}
	// Collision must not authorize cleanup; preserve unrelated schema.
	f.commitAttempted = false
	if err := f.setup(c, nil); !errors.Is(err, errSetup) || f.commitAttempted {
		t.Fatal("collision adopted")
	}
	if !errors.Is(f.owner(c, admin), errOwner) {
		t.Fatal("collision schema missing or adopted")
	}
	if _, err := admin.Exec(c, "DROP SCHEMA "+f.schema()+" RESTRICT"); err != nil {
		t.Fatal("collision control cleanup")
	}
	if err := closeConn(admin); err != nil {
		t.Fatal("admin close")
	}
	if err := f.setup(c, func(c context.Context, tx pgx.Tx) error {
		if err := tx.Commit(c); err != nil {
			return err
		}
		return errUnknown
	}); !errors.Is(err, errUnknown) || !f.setupClosed {
		t.Fatal("unknown physical commit control")
	}
	admin, err = f.admin(c)
	if err != nil || f.owner(c, admin) != nil {
		t.Fatal("independent ownership readback")
	}
	if !errors.Is(f.drop(c), errSessions) {
		t.Fatal("live tagged session not refused")
	}
	if _, err := admin.Exec(c, "SET search_path TO public"); err != nil || !errors.Is(f.guard(c, admin, "pg_catalog"), errGuard) {
		t.Fatal("actual path guard failed")
	}
	if _, err := admin.Exec(c, "SET search_path TO pg_catalog"); err != nil {
		t.Fatal("restore admin path")
	}
	if _, err := admin.Exec(c, "CREATE TABLE "+f.schema()+".unknown_object(id int)"); err != nil {
		t.Fatal("unknown dependency control")
	}
	if err := closeConn(admin); err != nil {
		t.Fatal("admin close")
	}
	marker := f.marker
	f.marker = "wrong-marker"
	err = f.drop(c)
	f.marker = marker
	if !errors.Is(err, errOwner) {
		t.Fatal("wrong marker not refused")
	}
	if !errors.Is(f.drop(c), errRestricted) {
		t.Fatal("unknown object not refused")
	}
	admin, err = f.admin(c)
	if err != nil {
		t.Fatal("admin connection")
	}
	var n int
	if err := admin.QueryRow(c, "SELECT count(*) FROM "+f.schema()+".es_stored_events").Scan(&n); err != nil || n != 0 {
		t.Fatal("partial cleanup escaped rollback")
	}
	if _, err := admin.Exec(c, "DROP TABLE "+f.schema()+".unknown_object RESTRICT"); err != nil {
		t.Fatal("unknown object control cleanup")
	}
	if err := closeConn(admin); err != nil {
		t.Fatal("admin close")
	}
	t.Log("DX02C_SETUP_AND_REFUSALS PASS")
}

func TestRealCloseRejectsAcquireWithSpareCapacity(t *testing.T) {
	f, c := liveFixture(t)
	if f.setup(c, nil) != nil || f.openPool(c) != nil {
		t.Fatal("fixture setup")
	}
	borrow, err := f.pool.Acquire(c)
	if err != nil {
		t.Fatal("borrow")
	}
	released := false
	defer func() {
		if !released {
			borrow.Release()
		}
	}()
	if f.pool.Stat().AcquiredConns() != 1 || f.pool.Config().MaxConns != 4 {
		t.Fatal("spare capacity precondition")
	}
	// Prewarm a spare connection. Otherwise the first Acquire can race
	// construction cancellation by Close instead of observing ErrClosedPool.
	spare, err := f.pool.Acquire(c)
	if err != nil {
		t.Fatal("prewarm spare")
	}
	spare.Release()
	if f.pool.Stat().IdleConns() < 1 {
		t.Fatal("idle spare precondition")
	}
	done := startClose(f.pool)
	defer func() {
		borrow.Release()
		released = true
		if err := waitClose(c, done); err != nil {
			t.Error("Close did not complete after release")
			return
		}
		f.pool = nil
	}()
	observe, cancel := context.WithTimeout(c, 2*time.Second)
	defer cancel()
	for {
		conn, err := f.pool.Acquire(observe)
		if errors.Is(err, puddle.ErrClosedPool) {
			break
		}
		if err != nil {
			t.Fatal("expected closed pool, not timeout or connection error")
		}
		conn.Release()
	}
	select {
	case <-done:
		t.Fatal("Close completed with held resource")
	default:
	}
	wait, cancelWait := context.WithTimeout(c, 100*time.Millisecond)
	defer cancelWait()
	if !errors.Is(waitClose(wait, done), errDrain) {
		t.Fatal("wait deadline not observed")
	}
	if !errors.Is(f.drop(c), errSessions) {
		t.Fatal("live pool schema not retained")
	}
	t.Log("DX02C_CLOSED_POOL_SPARE_CAPACITY PASS")
}

func TestOpenMissingConfigSubprocess(t *testing.T) {
	const child = "DX02C_OPEN_NEGATIVE_CHILD"
	if os.Getenv(child) == "1" {
		Open(t)
		t.Fatal("Open unexpectedly returned")
	}
	for _, mode := range []string{"optional", "required", "unsafe"} {
		t.Run(mode, func(t *testing.T) {
			c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(c, os.Args[0], "-test.run=^TestOpenMissingConfigSubprocess$", "-test.v")
			for _, v := range os.Environ() {
				if !strings.HasPrefix(v, "PG_URL=") && !strings.HasPrefix(v, "ES105_REQUIRE_PG=") && !strings.HasPrefix(v, "ES105_DISPOSABLE_ONLY=") {
					cmd.Env = append(cmd.Env, v)
				}
			}
			cmd.Env = append(cmd.Env, child+"=1")
			if mode == "required" {
				cmd.Env = append(cmd.Env, "ES105_REQUIRE_PG=1")
			} else if mode == "unsafe" {
				cmd.Env = append(cmd.Env, "PG_URL=postgresql://es105:secret-dsn@example.invalid/es105_test", "ES105_DISPOSABLE_ONLY=1")
			}
			out, err := cmd.CombinedOutput()
			if c.Err() != nil || strings.Contains(string(out), "secret-dsn") {
				t.Fatal("timeout or credential leak")
			}
			if mode == "optional" {
				if err != nil || !strings.Contains(string(out), "--- SKIP:") {
					t.Fatal("optional missing did not skip")
				}
			} else {
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(string(out), "invalid or missing disposable configuration") {
					t.Fatal("unsafe or required configuration did not fail")
				}
			}
		})
	}
}
