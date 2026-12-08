package pgtest

import (
	"context"
	"encoding/hex"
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
	// Actual server role and application-name checks, not DSN-only guards.
	if _, err := admin.Exec(c, "SET ROLE pg_read_all_data"); err != nil || !errors.Is(f.guard(c, admin, "pg_catalog"), errGuard) {
		t.Fatal("actual role guard failed")
	}
	if _, err := admin.Exec(c, "RESET ROLE"); err != nil {
		t.Fatal("reset role")
	}
	if _, err := admin.Exec(c, "SET application_name TO 'wrong-fixture'"); err != nil || !errors.Is(f.guard(c, admin, "pg_catalog"), errGuard) {
		t.Fatal("actual application-name guard failed")
	}
	if _, err := admin.Exec(c, "SELECT set_config('application_name',$1,false)", f.raw); err != nil {
		t.Fatal("restore application name")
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

func TestRealReconnectRechecksOwnership(t *testing.T) {
	f, c := liveFixture(t)
	if f.setup(c, nil) != nil || f.openPool(c) != nil {
		t.Fatal("fixture setup")
	}
	admin, err := f.admin(c)
	if err != nil {
		t.Fatal("admin connection")
	}
	defer closeConn(admin)
	if _, err := admin.Exec(c, "COMMENT ON SCHEMA "+f.schema()+" IS 'wrong-marker'"); err != nil {
		t.Fatal("marker control")
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "COMMENT ON SCHEMA "+f.schema()+" IS '"+f.marker+"'"); err != nil {
			t.Error("marker restoration failed; retain schema")
		}
	}()
	// Reset retires all old pool resources; a fresh connection must pass
	// AfterConnect ownership verification before it can be acquired.
	f.pool.Reset()
	observe, cancel := context.WithTimeout(c, 4*time.Second)
	defer cancel()
	conn, err := f.pool.Acquire(observe)
	if conn != nil {
		conn.Release()
		t.Fatal("reconnect accepted incorrect ownership")
	}
	if !errors.Is(err, errOwner) || observe.Err() != nil {
		t.Fatal("reconnect must reject ownership, not merely time out")
	}
	t.Log("DX02C_RECONNECT_OWNERSHIP PASS")
}

func TestRealLeakedBorrowSubprocess(t *testing.T) {
	const child = "DX02C_PUBLIC_LEAK_CHILD"
	const held = "DX02C_PUBLIC_LEAK_HELD "
	if os.Getenv("PG_URL") == "" && os.Getenv("ES105_REQUIRE_PG") != "1" {
		t.Skip("disposable PG16 required")
	}
	cfg, err := config(os.Getenv("PG_URL"), os.Getenv("ES105_DISPOSABLE_ONLY"))
	if err != nil {
		t.Fatal("invalid fixture configuration")
	}
	valid := func(v, prefix string) bool {
		if !strings.HasPrefix(v, prefix) {
			return false
		}
		id := strings.TrimPrefix(v, prefix)
		b, err := hex.DecodeString(id)
		return err == nil && len(b) == 16 && hex.EncodeToString(b) == id
	}
	if os.Getenv(child) == "1" {
		// Exercise the exported API itself, including its own cleanup
		// registration. No private fixture construction or cleanup hook.
		pool := Open(t)
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn, err := pool.Acquire(c)
		if err != nil || conn == nil || pool.Stat().AcquiredConns() != 1 {
			t.Fatal("child borrowed resource")
		}
		var raw, marker string
		if err := conn.QueryRow(c, "SELECT current_schema(), COALESCE(obj_description(current_schema()::regnamespace,'pg_namespace'),'')").Scan(&raw, &marker); err != nil ||
			!valid(raw, "es_pgtest_") || !valid(marker, "es_pgtest_owned:") {
			t.Fatal("child fixture identity not verified")
		}
		// This subprocess output is private to its parent; the random
		// marker is only used to verify the retained disposable schema.
		t.Logf("%s%s %s", held, raw, marker)
		// Intentionally never return the resource. Open's cleanup must
		// report its own drain deadline and retain the owned schema.
		return
	}
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(c, os.Args[0], "-test.run=^TestRealLeakedBorrowSubprocess$", "-test.v", "-test.timeout=20s")
	cmd.Env = append(os.Environ(), child+"=1")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	var raw, marker string
	records := 0
	for _, line := range strings.Split(string(out), "\n") {
		_, suffix, ok := strings.Cut(line, held)
		if !ok {
			continue
		}
		parts := strings.Fields(suffix)
		if len(parts) != 2 || !valid(parts[0], "es_pgtest_") || !valid(parts[1], "es_pgtest_owned:") {
			t.Fatal("invalid child identity record; discard disposable instance")
		}
		raw, marker = parts[0], parts[1]
		records++
	}
	if c.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != 1 || records != 1 ||
		!strings.Contains(string(out), "pgtest: fixture teardown failed; retain/discard disposable instance; schema="+raw+": "+errDrain.Error()) ||
		strings.Contains(string(out), "panic:") {
		t.Fatal("public Open child failure oracle not satisfied; discard disposable instance")
	}
	// Only after process exit, verify the exact child-reported identity
	// against an independent guarded database connection. Never infer
	// ownership from the schema prefix or adopt an unrelated schema.
	f := &fixture{cfg: cfg, raw: raw, marker: marker}
	admin, err := f.admin(c)
	if err != nil {
		t.Fatal("parent retained fixture connection")
	}
	if f.owner(c, admin) != nil {
		_ = closeConn(admin)
		t.Fatal("retained fixture ownership not verified")
	}
	var n int
	if err := admin.QueryRow(c, "SELECT count(*) FROM "+f.schema()+".es_stored_events").Scan(&n); err != nil || n != 0 {
		_ = closeConn(admin)
		t.Fatal("retained fixture table not verified")
	}
	if err := admin.QueryRow(c, "SELECT count(*) FROM pg_stat_activity WHERE application_name=$1 AND pid<>pg_backend_pid()", f.raw).Scan(&n); err != nil || n != 0 {
		_ = closeConn(admin)
		t.Fatal("retained fixture has live sessions; discard disposable instance")
	}
	if err := closeConn(admin); err != nil {
		t.Fatal("parent readback close")
	}
	if err := f.drop(c); err != nil {
		t.Fatalf("post-process cleanup refused; discard schema=%s", f.raw)
	}
	admin, err = f.admin(c)
	if err != nil {
		t.Fatal("parent final readback")
	}
	defer closeConn(admin)
	if !errors.Is(f.owner(c, admin), pgx.ErrNoRows) {
		t.Fatal("owned schema survived cleanup")
	}
	t.Log("DX02C_PUBLIC_LEAK_SUBPROCESS PASS")
}
