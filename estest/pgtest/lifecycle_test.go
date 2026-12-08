package pgtest

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/puddle/v2"
)

func TestUnsafeConfig(t *testing.T) {
	for _, tc := range []struct{ dsn, consent string }{
		{"", "1"},
		{"postgres://es105@127.0.0.1/es105_test", ""},
		{"postgres://es105@example.invalid/es105_test", "1"},
		{"postgres://other@127.0.0.1/es105_test", "1"},
		{"postgres://es105@127.0.0.1/postgres", "1"},
		{"postgres://es105@127.0.0.1/es105_test?search_path=public", "1"},
		{"host=127.0.0.1,example.invalid user=es105 dbname=es105_test", "1"},
		{"host=/tmp user=es105 dbname=es105_test", "1"},
	} {
		if cfg, err := checkedConfig(tc.dsn, tc.consent); err == nil || cfg != nil {
			t.Fatal("unsafe config accepted")
		}
	}
}

func fixtureFor(t *testing.T) *fixture {
	t.Helper()
	if os.Getenv("PG_URL") == "" && os.Getenv("ES105_REQUIRE_PG") != "1" {
		t.Skip("real PG16 required")
	}
	cfg, err := checkedConfig(os.Getenv("PG_URL"), os.Getenv("ES105_DISPOSABLE_ONLY"))
	if err != nil {
		t.Fatal(err)
	}
	f, err := newFixture(cfg.ConnConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.cleanup(t) })
	return f
}

func absent(t *testing.T, ctx context.Context, f *fixture) bool {
	t.Helper()
	conn, err := f.admin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer closeConn(conn)
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=$1)", f.name).Scan(&exists); err != nil {
		t.Fatal("schema presence read failed")
	}
	return !exists
}

func TestSetupRollbackCollisionUnknown(t *testing.T) {
	t.Run("rollback", func(t *testing.T) {
		f := fixtureFor(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := f.setup(ctx, false, true); err == nil || f.mayOwn || !absent(t, ctx, f) {
			t.Fatal("known rollback did not remove schema")
		}
	})
	t.Run("collision", func(t *testing.T) {
		f := fixtureFor(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := f.setup(ctx, false, false); err != nil {
			t.Fatal(err)
		}
		collision := &fixture{config: f.config.Copy(), name: f.name, marker: f.marker}
		if err := collision.setup(ctx, false, false); err == nil || collision.mayOwn || absent(t, ctx, f) {
			t.Fatal("collision adopted existing fixture")
		}
		collision.cleanup(t)
		if absent(t, ctx, f) {
			t.Fatal("collision cleanup removed existing schema")
		}
	})
	t.Run("unknown", func(t *testing.T) {
		f := fixtureFor(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := f.setup(ctx, true, false); err == nil || !f.mayOwn || !f.setupClosed || absent(t, ctx, f) {
			t.Fatal("unknown setup COMMIT not observable")
		}
		conn, err := f.admin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ok, err := f.owned(ctx, conn)
		var count int
		readErr := conn.QueryRow(ctx, "SELECT count(*) FROM "+f.schema()+".es_stream_heads").Scan(&count)
		closeErr := closeConn(conn)
		if err != nil || !ok || readErr != nil || closeErr != nil || count != 0 {
			t.Fatal("independent ownership/table read failed")
		}
		if err := f.drop(ctx); err != nil || !absent(t, ctx, f) {
			t.Fatal("unknown setup cleanup failed")
		}
		f.mayOwn = false
	})
}

func TestCleanupRefusals(t *testing.T) {
	f := fixtureFor(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := f.setup(ctx, false, false); err != nil {
		t.Fatal(err)
	}
	admin, err := f.admin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if guard(ctx, admin, "public", f.name) == nil {
		t.Fatal("incorrect actual search_path accepted")
	}
	if err := f.drop(ctx); err == nil || !strings.Contains(err.Error(), "live fixture sessions") {
		t.Fatal("live-session teardown not refused")
	}
	_ = closeConn(admin)
	f.marker += "wrong"
	err = f.drop(ctx)
	f.marker = strings.TrimSuffix(f.marker, "wrong")
	if err == nil || !strings.Contains(err.Error(), "ownership") || absent(t, ctx, f) {
		t.Fatal("ownership mismatch not refused")
	}
	admin, err = f.admin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	extra := f.schema() + ".unknown_dependent"
	_, err = admin.Exec(ctx, "CREATE TABLE "+extra+"(id bigint REFERENCES "+f.schema()+".es_stored_events(event_id))")
	_ = closeConn(admin)
	if err != nil {
		t.Fatal("dependent object setup failed")
	}
	if err := f.drop(ctx); err == nil || !strings.Contains(err.Error(), "restricted") {
		t.Fatal("unknown dependent object not refused")
	}
	admin, err = f.admin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var existing int
	err = admin.QueryRow(ctx, "SELECT count(*) FROM pg_tables WHERE schemaname=$1", f.name).Scan(&existing)
	if err != nil || existing != len(tables)+1 {
		_ = closeConn(admin)
		t.Fatal("partial teardown not rolled back")
	}
	_, err = admin.Exec(ctx, "DROP TABLE "+extra+" RESTRICT")
	_ = closeConn(admin)
	if err != nil {
		t.Fatal("application cleanup failed")
	}
}

func TestAcquireRejectedWhileCloseBlocked(t *testing.T) {
	pool := Open(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	held, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal("borrow failed")
	}
	defer func() {
		if held != nil {
			held.Release()
		}
	}()
	if pool.Stat().AcquiredConns() != 1 || pool.Stat().MaxConns() <= 1 {
		t.Fatal("spare capacity precondition failed")
	}
	done := make(chan error, 1)
	go func() { done <- waitClose(pool, drainLimit) }()
	for {
		if ctx.Err() != nil {
			t.Fatal("closed pool error not observed")
		}
		attempt, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		conn, err := pool.Acquire(attempt)
		cancel()
		if errors.Is(err, puddle.ErrClosedPool) {
			break
		}
		if err == nil {
			conn.Release()
		} else if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			t.Fatal("unexpected acquire failure")
		}
		runtime.Gosched()
	}
	select {
	case <-done:
		t.Fatal("Close returned while resource held")
	default:
	}
	held.Release()
	held = nil
	select {
	case err := <-done:
		if err != nil {
			t.Fatal("drain after release failed")
		}
	case <-ctx.Done():
		t.Fatal("drain did not finish")
	}
}

const childMode = "ES_PGTEST_NEGATIVE_CHILD"

func TestPublicFailureProcess(t *testing.T) {
	if mode := os.Getenv(childMode); mode != "" {
		pool := Open(t)
		if mode != "leak" {
			t.Fatal("unexpected public Open success")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		held, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal("leak borrow failed")
		}
		var schema string
		if err := held.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
			t.Fatal("leak schema read failed")
		}
		t.Log("LEAK_HELD " + schema)
		return
	}
	for _, mode := range []string{"required", "unsafe", "leak"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "leak" && os.Getenv("PG_URL") == "" {
				if os.Getenv("ES105_REQUIRE_PG") == "1" {
					t.Fatal("PG required")
				}
				t.Skip("real PG16 required")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPublicFailureProcess$", "-test.v", "-test.timeout=20s")
			cmd.Env = append(os.Environ(), childMode+"="+mode)
			switch mode {
			case "required":
				cmd.Env = append(cmd.Env, "PG_URL=", "ES105_REQUIRE_PG=1")
			case "unsafe":
				cmd.Env = append(cmd.Env, "PG_URL=postgres://es105@invalid.example/es105_test", "ES105_DISPOSABLE_ONLY=1")
			}
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != 1 || strings.Contains(string(out), "panic:") {
				t.Fatal("expected child failure not observed")
			}
			if mode == "required" && !strings.Contains(string(out), "explicit disposable PG_URL") {
				t.Fatal("required PG failure not observed")
			}
			if mode == "unsafe" && !strings.Contains(string(out), "unsafe fixture target") {
				t.Fatal("unsafe configuration failure not observed")
			}
			if mode != "leak" {
				return
			}
			match := regexp.MustCompile("LEAK_HELD (es_pgtest_[0-9a-f]{32})").FindStringSubmatch(string(out))
			if len(match) != 2 || !strings.Contains(string(out), "pool drain deadline; retain schema "+match[1]) {
				t.Fatal("leak failure marker missing")
			}
			cfg, err := checkedConfig(os.Getenv("PG_URL"), os.Getenv("ES105_DISPOSABLE_ONLY"))
			if err != nil {
				t.Fatal(err)
			}
			f := &fixture{config: cfg.ConnConfig, name: match[1], marker: "es_pgtest_owned:" + strings.TrimPrefix(match[1], "es_pgtest_")}
			if absent(t, ctx, f) {
				t.Fatal("leaked schema was destructively removed")
			}
			// Child process has exited; guarded teardown must still refuse any
			// remaining tagged sessions. Never terminate a backend.
			if err := f.drop(ctx); err != nil || !absent(t, ctx, f) {
				t.Fatal("post-process cleanup refused; discard disposable database")
			}
		})
	}
}

