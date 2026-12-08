package eventsourcing

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const lifecycleChild = "ES_DX02C_LIFECYCLE_CHILD"
const lifecycleNonce = "ES_DX02C_LIFECYCLE_NONCE"

var errLifecycleUnknown = errors.New("synthetic setup commit response lost")
var errLifecycleDrain = errors.New("fixture pool drain deadline")

// Test-only probe, not the public harness. All connections are independently
// guarded. No public fallback, destructive action on a live pool, or server
// termination. The parent owns the disposable subprocess and its schema ID.
func lifecycleConfig(t testing.TB, nonce, path string) *pgx.ConnConfig {
	t.Helper()
	if os.Getenv("ES105_DISPOSABLE_ONLY") != "1" {
		t.Fatal("explicit disposable consent required")
	}
	cfg, err := pgx.ParseConfig(os.Getenv("PG_URL"))
	if err != nil {
		t.Fatal("invalid fixture configuration")
	}
	loopback := func(host string) bool {
		ip := net.ParseIP(host)
		return host == "localhost" || ip != nil && ip.IsLoopback()
	}
	if !loopback(cfg.Host) || cfg.Database != "es105_test" || cfg.User != "es105" {
		t.Fatal("unsafe fixture target")
	}
	for _, fb := range cfg.Fallbacks {
		if !loopback(fb.Host) {
			t.Fatal("unsafe fixture fallback")
		}
	}
	if len(cfg.RuntimeParams) != 0 {
		t.Fatal("unexpected fixture runtime parameters")
	}
	cfg.ConnectTimeout = 3 * time.Second
	cfg.RuntimeParams = map[string]string{
		"search_path":       path,
		"application_name":  "es_dx02c_" + nonce,
		"statement_timeout": "3000",
		"lock_timeout":      "1500",
	}
	return cfg
}

func lifecycleGuard(c context.Context, conn *pgx.Conn, path string) error {
	var db, role, session, actual string
	var major int
	err := conn.QueryRow(c, "SELECT current_database(),current_user,session_user,current_setting('search_path'),current_setting('server_version_num')::int/10000").Scan(&db, &role, &session, &actual, &major)
	peer, ok := conn.PgConn().Conn().RemoteAddr().(*net.TCPAddr)
	if err != nil || db != "es105_test" || role != "es105" || session != "es105" || major != 16 || !ok || !peer.IP.IsLoopback() || actual != path {
		return errors.New("fixture connection guard failed")
	}
	return nil
}

func lifecycleAdmin(t testing.TB, c context.Context, nonce string) *pgx.Conn {
	t.Helper()
	cfg := lifecycleConfig(t, nonce, "pg_catalog")
	conn, err := pgx.ConnectConfig(c, cfg)
	if err != nil {
		t.Fatal("fixture admin connect failed")
	}
	if lifecycleGuard(c, conn, "pg_catalog") != nil {
		lifecycleCloseConn(conn)
		t.Fatal("fixture admin guard failed")
	}
	return conn
}

func lifecycleCloseConn(conn *pgx.Conn) {
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = conn.Close(c)
}

func lifecycleRollback(tx pgx.Tx) {
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = tx.Rollback(c)
}

func lifecycleSchema(nonce string) (string, string) {
	raw := "es_dx02c_" + nonce
	return raw, pgx.Identifier{raw}.Sanitize()
}

func lifecycleSetup(t testing.TB, nonce string, lost bool) error {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn := lifecycleAdmin(t, c, nonce)
	defer lifecycleCloseConn(conn)
	_, schema := lifecycleSchema(nonce)
	tx, err := conn.Begin(c)
	if err != nil {
		return errors.New("setup begin failed")
	}
	defer lifecycleRollback(tx)
	// Nonce is validated hex. No IF NOT EXISTS or adoption of an existing schema.
	if _, err := tx.Exec(c, "CREATE SCHEMA "+schema+"; COMMENT ON SCHEMA "+schema+" IS 'es_dx02c_owned:"+nonce+"'; CREATE TABLE "+schema+".probe(id int PRIMARY KEY); INSERT INTO "+schema+".probe VALUES(1)"); err != nil {
		return errors.New("setup DDL failed")
	}
	if err := tx.Commit(c); err != nil {
		return errLifecycleUnknown
	}
	if lost {
		return errLifecycleUnknown // physical COMMIT; synthetic lost response
	}
	return nil
}

// Ownership and absence of all other tagged sessions are checked before
// destructive DDL. A caller cannot obtain a cleanup-success result with
// a wrong marker or a live tagged backend. No backend termination.
func lifecycleDrop(t testing.TB, c context.Context, nonce string) error {
	t.Helper()
	conn := lifecycleAdmin(t, c, nonce)
	defer lifecycleCloseConn(conn)
	raw, schema := lifecycleSchema(nonce)
	tx, err := conn.Begin(c)
	if err != nil {
		return errors.New("cleanup begin failed")
	}
	defer lifecycleRollback(tx)
	var role, marker string
	err = tx.QueryRow(c, "SELECT r.rolname,COALESCE(obj_description(n.oid,'pg_namespace'),'') FROM pg_namespace n JOIN pg_roles r ON r.oid=n.nspowner WHERE n.nspname=$1", raw).Scan(&role, &marker)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil || role != "es105" || marker != "es_dx02c_owned:"+nonce {
		return errors.New("cleanup refused: ownership")
	}
	var n int
	if err := tx.QueryRow(c, "SELECT count(*) FROM pg_stat_activity WHERE application_name=$1 AND pid<>pg_backend_pid()", raw).Scan(&n); err != nil || n != 0 {
		return errors.New("cleanup refused: live fixture sessions")
	}
	if _, err := tx.Exec(c, "DROP TABLE "+schema+".probe RESTRICT; DROP SCHEMA "+schema+" RESTRICT"); err != nil {
		return errors.New("cleanup restricted")
	}
	if err := tx.Commit(c); err != nil {
		return errors.New("cleanup commit uncertain")
	}
	return nil
}

func lifecyclePresent(t testing.TB, c context.Context, nonce string) bool {
	t.Helper()
	conn := lifecycleAdmin(t, c, nonce)
	defer lifecycleCloseConn(conn)
	raw, schema := lifecycleSchema(nonce)
	var marker string
	err := conn.QueryRow(c, "SELECT COALESCE(obj_description(oid,'pg_namespace'),'') FROM pg_namespace WHERE nspname=$1", raw).Scan(&marker)
	if errors.Is(err, pgx.ErrNoRows) {
		return false
	}
	if err != nil || marker != "es_dx02c_owned:"+nonce {
		t.Fatal("unexpected fixture ownership")
	}
	var id int
	if err := conn.QueryRow(c, "SELECT id FROM "+schema+".probe").Scan(&id); err != nil || id != 1 {
		t.Fatal("fixture table not preserved")
	}
	return true
}

// A deadline bounds the caller's wait, not Close itself. On timeout this
// goroutine may remain blocked. Caller MUST NOT attempt schema teardown.
// This proof runs in a child test process, with an outer process deadline.
func lifecycleDrain(pool *pgxpool.Pool, limit time.Duration) error {
	done := make(chan struct{})
	go func() {
		pool.Close()
		close(done)
	}()
	c, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	select {
	case <-done:
		return nil
	case <-c.Done():
		return errLifecycleDrain
	}
}

func lifecycleChildRun(t *testing.T, nonce, mode string) {
	t.Helper()
	var pool *pgxpool.Pool
	setupAttempted := false
	// Registered before physical setup COMMIT. Cleanup uses a new connection,
	// even if setup returned an unknown outcome and the original is closed.
	t.Cleanup(func() {
		if !setupAttempted {
			return
		}
		if pool != nil {
			limit := 3 * time.Second
			if mode == "leak" {
				limit = 250 * time.Millisecond
			}
			if err := lifecycleDrain(pool, limit); err != nil {
				c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if !errors.Is(err, errLifecycleDrain) || !lifecyclePresent(t, c, nonce) {
					t.Error("unexpected drain failure or lost schema")
					return
				}
				// A separate guarded cleanup attempt would refuse live sessions.
				// Do not invoke destructive teardown on the timed-out pool.
				t.Errorf("DX02C_DRAIN_TIMEOUT_RETAINED schema=es_dx02c_%s", nonce)
				return
			}
		}
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := lifecycleDrop(t, c, nonce); err != nil {
			t.Error("fixture teardown failed")
			return
		}
		t.Log("DX02C_GUARDED_TEARDOWN PASS")
	})
	setupAttempted = true
	err := lifecycleSetup(t, nonce, mode == "unknown")
	if mode == "unknown" {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if !errors.Is(err, errLifecycleUnknown) || !lifecyclePresent(t, c, nonce) {
			t.Fatal("unknown setup not observed through independent connection")
		}
		t.Log("DX02C_SETUP_UNKNOWN_READBACK PASS")
		t.Error("DX02C_SETUP_UNKNOWN_EXPECTED_FAILURE")
		return
	}
	if err != nil {
		t.Fatal("setup failed")
	}
	_, schema := lifecycleSchema(nonce)
	path := schema + ", pg_catalog"
	cfg, err := pgxpool.ParseConfig(os.Getenv("PG_URL"))
	if err != nil {
		t.Fatal("fixture pool config failed")
	}
	cfg.ConnConfig = lifecycleConfig(t, nonce, path)
	cfg.MaxConns = 2
	cfg.MinConns = 0
	cfg.AfterConnect = func(c context.Context, conn *pgx.Conn) error {
		return lifecycleGuard(c, conn, path)
	}
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pool, err = pgxpool.NewWithConfig(c, cfg)
	if err != nil {
		t.Fatal("fixture pool creation failed")
	}
	borrow, err := pool.Acquire(c)
	if err != nil {
		t.Fatal("fixture borrow failed")
	}
	var id int
	if err := borrow.QueryRow(c, "SELECT id FROM probe").Scan(&id); err != nil || id != 1 {
		borrow.Release()
		t.Fatal("isolated read failed")
	}
	if mode == "leak" {
		// Intentionally leave one borrowed connection live at t.Cleanup.
		if pool.Stat().AcquiredConns() != 1 {
			t.Fatal("leak precondition failed")
		}
		t.Log("DX02C_BORROW_HELD")
		return
	}
	// Normal contract: caller ends work and releases all resources first.
	borrow.Release()
	if pool.Stat().AcquiredConns() != 0 {
		t.Fatal("normal release failed")
	}
	t.Log("DX02C_NORMAL_DRAIN_READY")
}

func TestESDX02C_BoundedLifecycleProbe(t *testing.T) {
	if os.Getenv("PG_URL") == "" {
		if os.Getenv("ES105_REQUIRE_PG") == "1" {
			t.Fatal("PG_URL required")
		}
		t.Skip("real disposable PostgreSQL 16 required")
	}
	if mode := os.Getenv(lifecycleChild); mode != "" {
		nonce := os.Getenv(lifecycleNonce)
		decoded, err := hex.DecodeString(nonce)
		if err != nil || len(decoded) != 16 || hex.EncodeToString(decoded) != nonce ||
			mode != "normal" && mode != "leak" && mode != "unknown" {
			t.Fatal("invalid lifecycle probe child")
		}
		lifecycleChildRun(t, nonce, mode)
		return
	}
	for _, mode := range []string{"normal", "leak", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			var bytes [16]byte
			if _, err := rand.Read(bytes[:]); err != nil {
				t.Fatal("nonce failed")
			}
			nonce := hex.EncodeToString(bytes[:])
			c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if lifecyclePresent(t, c, nonce) {
				t.Fatal("fixture collision")
			}
			cmd := exec.CommandContext(c, os.Args[0], "-test.run=^TestESDX02C_BoundedLifecycleProbe$", "-test.v", "-test.timeout=15s")
			cmd.Env = append(os.Environ(), lifecycleChild+"="+mode, lifecycleNonce+"="+nonce)
			out, err := cmd.CombinedOutput()
			if c.Err() != nil {
				t.Fatalf("probe process timeout; retain schema es_dx02c_%s; discard dedicated database", nonce)
			}
			log := string(out)
			if mode == "normal" {
				if err != nil || !strings.Contains(log, "DX02C_NORMAL_DRAIN_READY") || !strings.Contains(log, "DX02C_GUARDED_TEARDOWN PASS") || lifecyclePresent(t, c, nonce) {
					t.Fatal("normal teardown not proved")
				}
			} else {
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != 1 || strings.Contains(log, "panic:") {
					t.Fatal("child did not fail as expected")
				}
				switch mode {
				case "leak":
					if !strings.Contains(log, "DX02C_BORROW_HELD") || !strings.Contains(log, "DX02C_DRAIN_TIMEOUT_RETAINED schema=es_dx02c_"+nonce) ||
						strings.Contains(log, "DX02C_GUARDED_TEARDOWN PASS") || !lifecyclePresent(t, c, nonce) {
						t.Fatal("leak did not fail closed and retain schema")
					}
					// Only after child process exit, verify no live tagged sessions
					// before reclaiming its known fixture. A fresh admin connection
					// is not the pool and never terminates backends.
					if err := lifecycleDrop(t, c, nonce); err != nil {
						t.Fatalf("post-process cleanup refused; discard disposable database; schema=es_dx02c_%s", nonce)
					}
					if lifecyclePresent(t, c, nonce) {
						t.Fatal("owned schema survived post-process cleanup")
					}
				case "unknown":
					if !strings.Contains(log, "DX02C_SETUP_UNKNOWN_READBACK PASS") ||
						!strings.Contains(log, "DX02C_SETUP_UNKNOWN_EXPECTED_FAILURE") ||
						!strings.Contains(log, "DX02C_GUARDED_TEARDOWN PASS") || lifecyclePresent(t, c, nonce) {
						t.Fatal("unknown setup cleanup not proved")
					}
				}
			}
			t.Logf("ES_DX02C_LIFECYCLE_%s PASS", strings.ToUpper(mode))
		})
	}
}
