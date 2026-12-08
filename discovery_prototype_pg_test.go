package eventsourcing

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ============================================================================
// FORMAL INVARIANTS (MVP Discovery + Frozen Cohort Fan-Out + Snapshot Backfill)
// ============================================================================
//
// Let:
//   - E(org) be the set of committed rows in es_outbox joined with es_stored_events
//     for organization `org`.
//   - S(org) be the set of registered immutable subscriptions for `org`.
//   - Matches(s, e) <=> s.org_id == e.org_id AND e.event_type IN s.event_types.
//   - Delivered(s, e) <=> EXISTS row (s.reactor, e.event_id) in es_reactor_deliveries.
//   - InQueue(e) <=> EXISTS row (e.event_id) in es_discovery_queue for org.
//   - LiveObligation(s, e) <=> InQueue(e) AND (
//         barrier.head_event_id != e.event_id OR
//         (barrier.head_event_id == e.event_id AND
//          s.subscription_ordinal > barrier.fanout_cursor AND
//          s.subscription_ordinal <= barrier.fanout_end)
//     ).
//   - BackfillObligation(s, e) <=> s.backfill_end > 0 AND
//         s.backfill_cursor < e.event_id AND e.event_id <= s.backfill_end.
//
// I1 (Pairwise Completeness):
//   For every committed e in E(org) and every s in S(org) such that Matches(s, e):
//     Delivered(s, e) OR LiveObligation(s, e) OR BackfillObligation(s, e).
//
// I2 (Bounded Monotonic Fan-Out Progress):
//   When barrier.head_event_id > 0, V_fanout = barrier.fanout_end - barrier.fanout_cursor >= 0
//   strictly decreases on every non-terminal step. Terminal step deletes head_event_id
//   by exact primary key and resets head_event_id = 0, fanout_cursor = 0, fanout_end = 0.
//
// I3 (Bounded Monotonic Backfill Progress):
//   When s.backfill_end > 0, V_backfill = s.backfill_end - s.backfill_cursor >= 0
//   strictly decreases on every non-terminal step. Terminal step resets both to 0.
//
// I4 (Strict Single-Head Selection & Post-Commit Reporting):
//   Each fan-out tx processes at most ONE event (sticky head or MIN(event_id)).
//   Reports are returned only after physical SQL COMMIT succeeds.
// ============================================================================

const (
	protoMaxEventTypes       = 32
	protoMaxEventTypeLen     = 128
	protoMaxSubsPerStep      = 256
	protoMaxDeliveriesPerRun = 512
	protoMaxBackfillRows     = 512
	protoMaxTxTimeout        = 30 * time.Second
)

var (
	ErrSubscriptionConflict   = errors.New("eventsourcing: subscription already exists with different configuration")
	ErrDiscoveryIntegrity     = errors.New("eventsourcing: discovery canonical integrity check failed")
	ErrDiscoveryCommitUnknown = errors.New("eventsourcing: discovery commit outcome unknown")
)

type protoFixture struct {
	pool      *pgxpool.Pool
	schema    string
	rawSchema string
	marker    string
}

func protoIsLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func newProtoFixture(t *testing.T) *protoFixture {
	t.Helper()
	f, err := newProtoFixtureWithSetupCommit(t, nil)
	if err != nil {
		t.Fatalf("setup proto fixture: %v", err)
	}
	return f
}

type protoCommitFunc func(context.Context, pgx.Tx) error

func protoCommit(c context.Context, tx pgx.Tx, commit protoCommitFunc) error {
	if commit == nil {
		commit = func(c context.Context, tx pgx.Tx) error { return tx.Commit(c) }
	}
	if err := commit(c, tx); err != nil {
		return fmt.Errorf("%w: %v", ErrDiscoveryCommitUnknown, err)
	}
	return nil
}

func newProtoFixtureWithSetupCommit(t *testing.T, commit protoCommitFunc) (*protoFixture, error) {
	t.Helper()
	dsn := os.Getenv("PG_URL")
	if dsn == "" {
		if os.Getenv("ES105_REQUIRE_PG") == "1" {
			t.Fatal("PG_URL required when ES105_REQUIRE_PG=1")
		}
		t.Skip("real disposable PostgreSQL 16 required")
	}
	if os.Getenv("ES105_DISPOSABLE_ONLY") != "1" {
		t.Fatal("ES105_DISPOSABLE_ONLY=1 required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse PG_URL: %v", err)
	}
	if !protoIsLoopbackHost(cfg.ConnConfig.Host) {
		t.Fatal("refusing non-loopback host")
	}
	for _, fb := range cfg.ConnConfig.Fallbacks {
		if !protoIsLoopbackHost(fb.Host) {
			t.Fatal("refusing non-loopback fallback host")
		}
	}
	if cfg.ConnConfig.Database != testDBName || cfg.ConnConfig.User != testDBUser {
		t.Fatalf("refusing unexpected db/user %s/%s", cfg.ConnConfig.Database, cfg.ConnConfig.User)
	}
	cfg.MaxConns = 12

	var nonce [24]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatalf("nonce: %v", err)
	}
	rawSchema := fmt.Sprintf("es_proto_%x", nonce[:12])
	marker := fmt.Sprintf("es_proto_owned_fixture:%x", nonce[12:])
	identSchema := pgx.Identifier{rawSchema}.Sanitize()

	// Pin search_path on every pool connection so existing Store/Reactor methods
	// operate inside the isolated schema without public fallback.
	cfg.ConnConfig.RuntimeParams["search_path"] = identSchema + ", pg_catalog"

	// Verify the actual connection before any fixture DDL, including reconnects.
	cfg.AfterConnect = func(c context.Context, conn *pgx.Conn) error {
		var db, user, sessionUser, path string
		var major int
		if err := conn.QueryRow(c, `SELECT current_database(), current_user, session_user, current_setting('search_path'), current_setting('server_version_num')::int / 10000`).Scan(&db, &user, &sessionUser, &path, &major); err != nil {
			return err
		}
		// Validate the client TCP peer; server-side inet_server_addr may be a Docker bridge address.
		peer, ok := conn.PgConn().Conn().RemoteAddr().(*net.TCPAddr)
		if db != testDBName || user != testDBUser || sessionUser != testDBUser || major != 16 || !ok || !peer.IP.IsLoopback() || path != identSchema+", pg_catalog" {
			return errors.New("unexpected disposable fixture connection")
		}
		return nil
	}
	setupCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(setupCtx, cfg)
	if err != nil {
		t.Fatalf("connect pool: %v", err)
	}

	f := &protoFixture{pool: pool, schema: identSchema, rawSchema: rawSchema, marker: marker}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err := f.teardown(cleanupCtx)
		pool.Close()
		if err != nil {
			t.Errorf("proto fixture teardown failed: %v", err)
		}
	})
	return f, f.setup(setupCtx, commit)
}

func (f *protoFixture) setup(ctx context.Context, commit protoCommitFunc) error {
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollbackOwnedTx(ctx, tx)

	var db, user, sessionUser string
	var major int
	if err := tx.QueryRow(ctx, `SELECT current_database(), current_user, session_user, current_setting('server_version_num')::int / 10000`).
		Scan(&db, &user, &sessionUser, &major); err != nil {
		return err
	}
	if db != testDBName || user != testDBUser || sessionUser != testDBUser || major != 16 {
		return fmt.Errorf("unexpected server %s/%s/%s pg=%d", db, user, sessionUser, major)
	}

	if _, err := tx.Exec(ctx, "CREATE SCHEMA "+f.schema); err != nil {
		return err
	}
	// Marker contains only a fixed prefix and random hexadecimal digits.
	if _, err := tx.Exec(ctx, "COMMENT ON SCHEMA "+f.schema+" IS '"+f.marker+"'"); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "SET LOCAL search_path TO "+f.schema+", pg_catalog"); err != nil {
		return err
	}

	for _, name := range []string{
		"0001_init.sql", "0002_snapshots.sql", "0003_projection_generations.sql",
		"0004_reactors.sql", "0005_reactor_seed_scan.sql", "0006_reactor_inflight_lease_idx.sql",
	} {
		sqlBytes, err := MigrationSQL(name)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sqlBytes)); err != nil {
			return fmt.Errorf("apply %s: %w", name, err)
		}
	}

	if _, err := tx.Exec(ctx, f.prototypeDDL()); err != nil {
		return fmt.Errorf("apply prototype DDL: %w", err)
	}
	return protoCommit(ctx, tx, commit)
}

func (f *protoFixture) prototypeDDL() string {
	return fmt.Sprintf(`
CREATE TABLE %[1]s.es_proto_tenant_barriers (
	org_id text PRIMARY KEY,
	next_sub_ordinal bigint NOT NULL DEFAULT 1 CHECK (next_sub_ordinal >= 1),
	head_event_id bigint NOT NULL DEFAULT 0 CHECK (head_event_id >= 0),
	fanout_cursor bigint NOT NULL DEFAULT 0 CHECK (fanout_cursor >= 0),
	fanout_end bigint NOT NULL DEFAULT 0 CHECK (fanout_end >= 0 AND fanout_cursor <= fanout_end),
	updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
	CHECK ((head_event_id = 0 AND fanout_cursor = 0 AND fanout_end = 0) OR head_event_id > 0)
);

CREATE TABLE %[1]s.es_proto_subscriptions (
	org_id text NOT NULL,
	reactor text NOT NULL CHECK (length(reactor) BETWEEN 1 AND 128),
	subscription_ordinal bigint NOT NULL CHECK (subscription_ordinal >= 1),
	event_types text[] NOT NULL CHECK (cardinality(event_types) BETWEEN 1 AND 32),
	backfill_cursor bigint NOT NULL DEFAULT 0 CHECK (backfill_cursor >= 0),
	backfill_end bigint NOT NULL DEFAULT 0 CHECK (backfill_end >= 0 AND backfill_cursor <= backfill_end),
	created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
	PRIMARY KEY (org_id, reactor),
	UNIQUE (org_id, subscription_ordinal)
);

CREATE TABLE %[1]s.es_proto_discovery_queue (
	event_id bigint PRIMARY KEY REFERENCES %[1]s.es_outbox(event_id) ON DELETE RESTRICT,
	org_id text NOT NULL,
	event_type text NOT NULL
);

CREATE INDEX es_proto_discovery_queue_org_idx
	ON %[1]s.es_proto_discovery_queue (org_id, event_id) INCLUDE (event_type);

CREATE FUNCTION %[1]s.es_proto_capture_outbox_fn()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
BEGIN
	INSERT INTO %[1]s.es_proto_discovery_queue (event_id, org_id, event_type)
	SELECT NEW.event_id, e.org_id, e.event_type
	FROM %[1]s.es_stored_events e
	WHERE e.event_id = NEW.event_id;

	IF NOT FOUND THEN
		RAISE EXCEPTION 'es_proto_capture_outbox_fn: missing canonical stored event %%', NEW.event_id;
	END IF;
	RETURN NEW;
END;
$$;

CREATE TRIGGER es_proto_outbox_after_insert_trg
AFTER INSERT ON %[1]s.es_outbox
FOR EACH ROW
EXECUTE FUNCTION %[1]s.es_proto_capture_outbox_fn();
`, f.schema)
}

func (f *protoFixture) installCaptureTrigger(ctx context.Context) error {
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollbackOwnedTx(ctx, tx)
	sql := fmt.Sprintf(`
CREATE FUNCTION %[1]s.es_proto_capture_outbox_fn()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
BEGIN
	INSERT INTO %[1]s.es_proto_discovery_queue (event_id, org_id, event_type)
	SELECT NEW.event_id, e.org_id, e.event_type
	FROM %[1]s.es_stored_events e
	WHERE e.event_id = NEW.event_id;

	IF NOT FOUND THEN
		RAISE EXCEPTION 'es_proto_capture_outbox_fn: missing canonical stored event %%', NEW.event_id;
	END IF;
	RETURN NEW;
END;
$$;

CREATE TRIGGER es_proto_outbox_after_insert_trg
AFTER INSERT ON %[1]s.es_outbox
FOR EACH ROW
EXECUTE FUNCTION %[1]s.es_proto_capture_outbox_fn();
`, f.schema)
	if _, err := tx.Exec(ctx, sql); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (f *protoFixture) dropCaptureTrigger(ctx context.Context) error {
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollbackOwnedTx(ctx, tx)
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DROP TRIGGER IF EXISTS es_proto_outbox_after_insert_trg ON %s.es_outbox`, f.schema)); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DROP FUNCTION IF EXISTS %s.es_proto_capture_outbox_fn()`, f.schema)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (f *protoFixture) teardown(ctx context.Context) error {
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollbackOwnedTx(ctx, tx)
	var owner string
	var marker string
	err = tx.QueryRow(ctx, `SELECT r.rolname, COALESCE(pg_catalog.obj_description(n.oid, 'pg_namespace'), '') FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_roles r ON r.oid=n.nspowner WHERE n.nspname=$1`, f.rawSchema).Scan(&owner, &marker)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if owner != testDBUser || marker != f.marker {
		return errors.New("refusing cleanup of schema without exact fixture ownership")
	}

	if _, err := tx.Exec(ctx, fmt.Sprintf(`DROP TRIGGER IF EXISTS es_proto_outbox_after_insert_trg ON %s.es_outbox`, f.schema)); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, fmt.Sprintf(`DROP FUNCTION IF EXISTS %s.es_proto_capture_outbox_fn()`, f.schema)); err != nil {
		return err
	}
	tables := []string{
		"es_proto_discovery_queue", "es_proto_subscriptions", "es_proto_tenant_barriers",
		"es_reactor_deliveries", "es_reactor_seed_cursors", "es_snapshots",
		"es_projection_active_generations", "es_checkpoints", "es_receipts",
		"es_outbox", "es_stored_events", "es_stream_heads",
	}
	for _, tbl := range tables {
		if _, err := tx.Exec(ctx, "DROP TABLE "+f.schema+"."+tbl+" RESTRICT"); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, "DROP SCHEMA "+f.schema+" RESTRICT"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type protoSubscription struct {
	OrgID          string
	Reactor        string
	Ordinal        int64
	EventTypes     []string
	BackfillCursor int64
	BackfillEnd    int64
}

func protoNormalizeEventTypes(types []string) ([]string, error) {
	if len(types) == 0 || len(types) > protoMaxEventTypes*4 {
		return nil, ErrInvalidEvent
	}
	cp := slices.Clone(types)
	slices.Sort(cp)
	cp = slices.Compact(cp)
	if len(cp) > protoMaxEventTypes {
		return nil, ErrInvalidEvent
	}
	for _, typ := range cp {
		if typ == "" || len(typ) > protoMaxEventTypeLen {
			return nil, ErrInvalidEvent
		}
	}
	return cp, nil
}

type protoRegisterHooks struct {
	AfterBegin   func(context.Context, pgx.Tx) error
	AfterCeiling func(context.Context, pgx.Tx, int64) error
	CommitFunc   protoCommitFunc
}

func protoRegisterSubscription(ctx context.Context, pool *pgxpool.Pool, orgID, reactor string, eventTypes []string) (protoSubscription, error) {
	return protoRegisterWithHooks(ctx, pool, orgID, reactor, eventTypes, protoRegisterHooks{})
}
func protoRegisterWithHooks(ctx context.Context, pool *pgxpool.Pool, orgID, reactor string, eventTypes []string, hooks protoRegisterHooks) (protoSubscription, error) {
	normalized, err := protoNormalizeEventTypes(eventTypes)
	if pool == nil || err != nil || orgID == "" || reactor == "" || len(reactor) > 128 {
		return protoSubscription{}, ErrInvalidEvent
	}
	txCtx, cancel := context.WithTimeout(ctx, protoMaxTxTimeout)
	defer cancel()

	tx, err := pool.BeginTx(txCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return protoSubscription{}, err
	}
	defer rollbackOwnedTx(txCtx, tx)
	if hooks.AfterBegin != nil {
		if err := hooks.AfterBegin(txCtx, tx); err != nil {
			return protoSubscription{}, err
		}
	}

	if _, err := tx.Exec(txCtx, `INSERT INTO es_proto_tenant_barriers (org_id) VALUES ($1) ON CONFLICT DO NOTHING`, orgID); err != nil {
		return protoSubscription{}, err
	}
	var nextOrdinal, headEventID int64
	if err := tx.QueryRow(txCtx, `SELECT next_sub_ordinal, head_event_id FROM es_proto_tenant_barriers WHERE org_id = $1 FOR UPDATE`, orgID).
		Scan(&nextOrdinal, &headEventID); err != nil {
		return protoSubscription{}, err
	}

	// Separate statement after barrier lock observes fresh MVCC snapshot.
	var existing protoSubscription
	err = tx.QueryRow(txCtx, `SELECT org_id, reactor, subscription_ordinal, event_types, backfill_cursor, backfill_end FROM es_proto_subscriptions WHERE org_id = $1 AND reactor = $2`, orgID, reactor).
		Scan(&existing.OrgID, &existing.Reactor, &existing.Ordinal, &existing.EventTypes, &existing.BackfillCursor, &existing.BackfillEnd)
	if err == nil {
		existingNorm, normErr := protoNormalizeEventTypes(existing.EventTypes)
		if normErr != nil || !slices.Equal(existingNorm, normalized) {
			return protoSubscription{}, ErrSubscriptionConflict
		}
		if err := protoCommit(txCtx, tx, hooks.CommitFunc); err != nil {
			return protoSubscription{}, err
		}
		return existing, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return protoSubscription{}, err
	}

	var maxStoredID int64
	if err := tx.QueryRow(txCtx, `SELECT COALESCE(MAX(event_id), 0) FROM es_stored_events WHERE org_id = $1`, orgID).
		Scan(&maxStoredID); err != nil {
		return protoSubscription{}, err
	}
	backfillEnd := max(maxStoredID, headEventID)
	if hooks.AfterCeiling != nil {
		if err := hooks.AfterCeiling(txCtx, tx, backfillEnd); err != nil {
			return protoSubscription{}, err
		}
	}

	sub := protoSubscription{
		OrgID:          orgID,
		Reactor:        reactor,
		Ordinal:        nextOrdinal,
		EventTypes:     normalized,
		BackfillCursor: 0,
		BackfillEnd:    backfillEnd,
	}
	if _, err := tx.Exec(txCtx, `INSERT INTO es_proto_subscriptions (org_id, reactor, subscription_ordinal, event_types, backfill_cursor, backfill_end) VALUES ($1, $2, $3, $4, 0, $5)`,
		sub.OrgID, sub.Reactor, sub.Ordinal, sub.EventTypes, sub.BackfillEnd); err != nil {
		return protoSubscription{}, err
	}
	if _, err := tx.Exec(txCtx, `UPDATE es_proto_tenant_barriers SET next_sub_ordinal = next_sub_ordinal + 1, updated_at = clock_timestamp() WHERE org_id = $1`, orgID); err != nil {
		return protoSubscription{}, err
	}
	if err := protoCommit(txCtx, tx, hooks.CommitFunc); err != nil {
		return protoSubscription{}, err
	}
	return sub, nil
}

type protoFanOutBudget struct {
	MaxSubscriptions int
	MaxDeliveries    int
	TxTimeout        time.Duration
	BeforeDelete     func(ctx context.Context, tx pgx.Tx) error
	BeforeCommit     func(ctx context.Context, tx pgx.Tx) error
	AfterBegin       func(context.Context, pgx.Tx) error
	CommitFunc       func(context.Context, pgx.Tx) error
}

func (b protoFanOutBudget) valid() bool {
	return b.MaxSubscriptions >= 1 && b.MaxSubscriptions <= protoMaxSubsPerStep &&
		b.MaxDeliveries >= 1 && b.MaxDeliveries <= protoMaxDeliveriesPerRun &&
		b.TxTimeout >= time.Millisecond && b.TxTimeout <= protoMaxTxTimeout
}

type protoFanOutReport struct {
	EventID             int64
	ScannedSubs         int
	ConsumedPrefixSubs  int
	CandidateAttempts   int
	InsertedDeliveries  int
	EventCompleted      bool
	QueueEmpty          bool
	RemainingCohortSpan int64
}

func protoDiscoverOneStep(ctx context.Context, pool *pgxpool.Pool, orgID string, budget protoFanOutBudget) (protoFanOutReport, error) {
	if pool == nil || orgID == "" || !budget.valid() {
		return protoFanOutReport{}, ErrInvalidEvent
	}
	txCtx, cancel := context.WithTimeout(ctx, budget.TxTimeout)
	defer cancel()

	tx, err := pool.BeginTx(txCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return protoFanOutReport{}, err
	}
	defer rollbackOwnedTx(txCtx, tx)
	if budget.AfterBegin != nil {
		if err := budget.AfterBegin(txCtx, tx); err != nil {
			return protoFanOutReport{}, err
		}
	}
	commitFn := budget.CommitFunc
	if commitFn == nil {
		commitFn = func(c context.Context, tx pgx.Tx) error { return tx.Commit(c) }
	}

	if _, err := tx.Exec(txCtx, `INSERT INTO es_proto_tenant_barriers (org_id) VALUES ($1) ON CONFLICT DO NOTHING`, orgID); err != nil {
		return protoFanOutReport{}, err
	}
	var nextSubOrdinal, headEventID, fanoutCursor, fanoutEnd int64
	if err := tx.QueryRow(txCtx, `SELECT next_sub_ordinal, head_event_id, fanout_cursor, fanout_end FROM es_proto_tenant_barriers WHERE org_id = $1 FOR UPDATE`, orgID).
		Scan(&nextSubOrdinal, &headEventID, &fanoutCursor, &fanoutEnd); err != nil {
		return protoFanOutReport{}, err
	}

	var rep protoFanOutReport
	var eventID int64
	var queueEventType string
	if headEventID > 0 {
		err = tx.QueryRow(txCtx, `SELECT event_id, event_type FROM es_proto_discovery_queue WHERE org_id = $1 AND event_id = $2`, orgID, headEventID).
			Scan(&eventID, &queueEventType)
		if err != nil {
			return protoFanOutReport{}, fmt.Errorf("%w: sticky head %d: %v", ErrDiscoveryIntegrity, headEventID, err)
		}
	} else {
		err = tx.QueryRow(txCtx, `SELECT event_id, event_type FROM es_proto_discovery_queue WHERE org_id = $1 ORDER BY event_id ASC LIMIT 1`, orgID).
			Scan(&eventID, &queueEventType)
		if errors.Is(err, pgx.ErrNoRows) {
			rep.QueueEmpty = true
			if err := commitFn(txCtx, tx); err != nil {
				return protoFanOutReport{}, fmt.Errorf("%w: %v", ErrDiscoveryCommitUnknown, err)
			}
			return rep, nil
		}
		if err != nil {
			return protoFanOutReport{}, err
		}
		fanoutCursor = 0
		fanoutEnd = nextSubOrdinal - 1
	}

	// Verify canonical source tenant, event_type, and outbox eligibility before fan-out.
	var canonicalType string
	err = tx.QueryRow(txCtx, `SELECT e.event_type FROM es_stored_events e JOIN es_outbox o ON o.event_id = e.event_id WHERE e.event_id = $1 AND e.org_id = $2`, eventID, orgID).
		Scan(&canonicalType)
	if err != nil || canonicalType != queueEventType {
		return protoFanOutReport{}, fmt.Errorf("%w: canonical mismatch for event %d (queue=%q canonical=%q err=%v)",
			ErrDiscoveryIntegrity, eventID, queueEventType, canonicalType, err)
	}
	rep.EventID = eventID

	var candidates []string
	lastOrdinal := fanoutCursor
	cohortCompleted := false

	if fanoutEnd == 0 || fanoutCursor >= fanoutEnd {
		cohortCompleted = true
	} else {
		rows, err := tx.Query(txCtx, `SELECT subscription_ordinal, reactor, event_types FROM es_proto_subscriptions WHERE org_id = $1 AND subscription_ordinal > $2 AND subscription_ordinal <= $3 ORDER BY subscription_ordinal ASC LIMIT $4`,
			orgID, fanoutCursor, fanoutEnd, budget.MaxSubscriptions)
		if err != nil {
			return protoFanOutReport{}, err
		}
		hitDeliveryCap := false
		for rows.Next() {
			var ord int64
			var reactor string
			var types []string
			if err := rows.Scan(&ord, &reactor, &types); err != nil {
				rows.Close()
				return protoFanOutReport{}, err
			}
			rep.ScannedSubs++
			if slices.Contains(types, canonicalType) {
				if len(candidates) >= budget.MaxDeliveries {
					hitDeliveryCap = true
					break
				}
				candidates = append(candidates, reactor)
			}
			rep.ConsumedPrefixSubs++
			lastOrdinal = ord
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return protoFanOutReport{}, err
		}
		rows.Close()

		if !hitDeliveryCap && (lastOrdinal == fanoutEnd || rep.ScannedSubs < budget.MaxSubscriptions) {
			cohortCompleted = true
		}
	}

	rep.CandidateAttempts = len(candidates)
	if len(candidates) > 0 {
		tag, err := tx.Exec(txCtx, `INSERT INTO es_reactor_deliveries (reactor, event_id) SELECT r, $2 FROM unnest($1::text[]) AS r WHERE EXISTS ( SELECT 1 FROM es_outbox o JOIN es_stored_events e ON e.event_id = o.event_id WHERE o.event_id = $2 AND e.org_id = $3 ) ON CONFLICT (reactor, event_id) DO NOTHING`,
			candidates, eventID, orgID)
		if err != nil {
			return protoFanOutReport{}, err
		}
		rep.InsertedDeliveries = int(tag.RowsAffected())

		// Verify all candidate deliveries actually exist in es_reactor_deliveries
		// before advancing fanoutCursor or deleting the queue item.
		var presentCount int
		if err := tx.QueryRow(txCtx, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE event_id = $1 AND reactor = ANY($2::text[])`,
			eventID, candidates).Scan(&presentCount); err != nil {
			return protoFanOutReport{}, err
		}
		if presentCount != len(candidates) {
			return protoFanOutReport{}, fmt.Errorf("%w: delivery registration incomplete (%d/%d)",
				ErrDiscoveryIntegrity, presentCount, len(candidates))
		}
	}

	if budget.BeforeDelete != nil {
		if err := budget.BeforeDelete(txCtx, tx); err != nil {
			return protoFanOutReport{}, err
		}
	}

	if cohortCompleted {
		tag, err := tx.Exec(txCtx, `DELETE FROM es_proto_discovery_queue WHERE org_id = $1 AND event_id = $2`, orgID, eventID)
		if err != nil {
			return protoFanOutReport{}, err
		}
		if tag.RowsAffected() != 1 {
			return protoFanOutReport{}, fmt.Errorf("%w: exact ACK expected 1 deleted row for event %d, got %d",
				ErrDiscoveryIntegrity, eventID, tag.RowsAffected())
		}
		if _, err := tx.Exec(txCtx, `UPDATE es_proto_tenant_barriers SET head_event_id = 0, fanout_cursor = 0, fanout_end = 0, updated_at = clock_timestamp() WHERE org_id = $1`, orgID); err != nil {
			return protoFanOutReport{}, err
		}
		rep.EventCompleted = true
		rep.RemainingCohortSpan = 0
	} else {
		if _, err := tx.Exec(txCtx, `UPDATE es_proto_tenant_barriers SET head_event_id = $2, fanout_cursor = $3, fanout_end = $4, updated_at = clock_timestamp() WHERE org_id = $1`, orgID, eventID, lastOrdinal, fanoutEnd); err != nil {
			return protoFanOutReport{}, err
		}
		rep.EventCompleted = false
		rep.RemainingCohortSpan = fanoutEnd - lastOrdinal
	}

	if budget.BeforeCommit != nil {
		if err := budget.BeforeCommit(txCtx, tx); err != nil {
			return protoFanOutReport{}, err
		}
	}
	if err := commitFn(txCtx, tx); err != nil {
		return protoFanOutReport{}, fmt.Errorf("%w: %v", ErrDiscoveryCommitUnknown, err)
	}
	return rep, nil
}

type protoBackfillBudget struct {
	MaxScanRows   int
	MaxDeliveries int
	TxTimeout     time.Duration
	CommitFunc    protoCommitFunc
}

func (b protoBackfillBudget) valid() bool {
	return b.MaxScanRows >= 1 && b.MaxScanRows <= protoMaxBackfillRows &&
		b.MaxDeliveries >= 1 && b.MaxDeliveries <= protoMaxDeliveriesPerRun &&
		b.TxTimeout >= time.Millisecond && b.TxTimeout <= protoMaxTxTimeout
}

type protoBackfillReport struct {
	ScannedRows        int
	ConsumedPrefixRows int
	CandidateAttempts  int
	InsertedDeliveries int
	Completed          bool
	RemainingSpan      int64
}

func protoBackfillStep(ctx context.Context, pool *pgxpool.Pool, orgID, reactor string, budget protoBackfillBudget) (protoBackfillReport, error) {
	if pool == nil || orgID == "" || reactor == "" || !budget.valid() {
		return protoBackfillReport{}, ErrInvalidEvent
	}
	txCtx, cancel := context.WithTimeout(ctx, budget.TxTimeout)
	defer cancel()

	tx, err := pool.BeginTx(txCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return protoBackfillReport{}, err
	}
	defer rollbackOwnedTx(txCtx, tx)

	var cursor, end int64
	var eventTypes []string
	err = tx.QueryRow(txCtx, `SELECT backfill_cursor, backfill_end, event_types FROM es_proto_subscriptions WHERE org_id = $1 AND reactor = $2 FOR UPDATE`, orgID, reactor).
		Scan(&cursor, &end, &eventTypes)
	if err != nil {
		return protoBackfillReport{}, err
	}
	var rep protoBackfillReport
	if end == 0 || cursor >= end {
		rep.Completed = true
		if err := protoCommit(txCtx, tx, budget.CommitFunc); err != nil {
			return protoBackfillReport{}, err
		}
		return rep, nil
	}

	rows, err := tx.Query(txCtx, `SELECT e.event_id, e.event_type FROM es_stored_events e JOIN es_outbox o ON o.event_id = e.event_id WHERE e.org_id = $1 AND e.event_id > $2 AND e.event_id <= $3 ORDER BY e.event_id ASC LIMIT $4`,
		orgID, cursor, end, budget.MaxScanRows)
	if err != nil {
		return protoBackfillReport{}, err
	}
	var matchedIDs []int64
	lastID := cursor
	hitDeliveryCap := false
	for rows.Next() {
		var id int64
		var typ string
		if err := rows.Scan(&id, &typ); err != nil {
			rows.Close()
			return protoBackfillReport{}, err
		}
		rep.ScannedRows++
		if slices.Contains(eventTypes, typ) {
			if len(matchedIDs) >= budget.MaxDeliveries {
				hitDeliveryCap = true
				break
			}
			matchedIDs = append(matchedIDs, id)
		}
		rep.ConsumedPrefixRows++
		lastID = id
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return protoBackfillReport{}, err
	}
	rows.Close()

	rep.CandidateAttempts = len(matchedIDs)
	if len(matchedIDs) > 0 {
		tag, err := tx.Exec(txCtx, `INSERT INTO es_reactor_deliveries (reactor, event_id) SELECT $1, id FROM unnest($2::bigint[]) AS id ON CONFLICT (reactor, event_id) DO NOTHING`, reactor, matchedIDs)
		if err != nil {
			return protoBackfillReport{}, err
		}
		rep.InsertedDeliveries = int(tag.RowsAffected())

		var presentCount int
		if err := tx.QueryRow(txCtx, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE reactor = $1 AND event_id = ANY($2::bigint[])`,
			reactor, matchedIDs).Scan(&presentCount); err != nil {
			return protoBackfillReport{}, err
		}
		if presentCount != len(matchedIDs) {
			return protoBackfillReport{}, fmt.Errorf("%w: backfill delivery verification failed (%d/%d)",
				ErrDiscoveryIntegrity, presentCount, len(matchedIDs))
		}
	}

	done := !hitDeliveryCap && (lastID == end || rep.ScannedRows < budget.MaxScanRows)
	if done {
		if _, err := tx.Exec(txCtx, `UPDATE es_proto_subscriptions SET backfill_cursor = 0, backfill_end = 0 WHERE org_id = $1 AND reactor = $2`, orgID, reactor); err != nil {
			return protoBackfillReport{}, err
		}
		rep.Completed = true
		rep.RemainingSpan = 0
	} else {
		if _, err := tx.Exec(txCtx, `UPDATE es_proto_subscriptions SET backfill_cursor = $3 WHERE org_id = $1 AND reactor = $2`, orgID, reactor, lastID); err != nil {
			return protoBackfillReport{}, err
		}
		rep.Completed = false
		rep.RemainingSpan = end - lastID
	}

	if err := protoCommit(txCtx, tx, budget.CommitFunc); err != nil {
		return protoBackfillReport{}, err
	}
	return rep, nil
}

// checkPrototypeCompletenessInvariant evaluates Formal Invariant I1 in a single
// REPEATABLE READ READ ONLY snapshot, returning the count of uncovered pairs.
func checkPrototypeCompletenessInvariant(ctx context.Context, pool *pgxpool.Pool, orgID string) (int, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return 0, err
	}
	defer rollbackOwnedTx(ctx, tx)

	var violations int
	err = tx.QueryRow(ctx, `
		WITH barrier AS (
			SELECT COALESCE((SELECT head_event_id FROM es_proto_tenant_barriers WHERE org_id = $1), 0) AS head_event_id,
			       COALESCE((SELECT fanout_cursor FROM es_proto_tenant_barriers WHERE org_id = $1), 0) AS fanout_cursor,
			       COALESCE((SELECT fanout_end FROM es_proto_tenant_barriers WHERE org_id = $1), 0) AS fanout_end
		)
		SELECT COUNT(*)
		FROM es_stored_events e
		JOIN es_outbox o ON o.event_id = e.event_id
		JOIN es_proto_subscriptions s ON s.org_id = e.org_id AND e.event_type = ANY(s.event_types)
		CROSS JOIN barrier b
		WHERE e.org_id = $1
		  AND NOT EXISTS (
			SELECT 1 FROM es_reactor_deliveries d
			WHERE d.reactor = s.reactor AND d.event_id = e.event_id
		  )
		  AND NOT (
			EXISTS (SELECT 1 FROM es_proto_discovery_queue q WHERE q.org_id = $1 AND q.event_id = e.event_id)
			AND (
				b.head_event_id <> e.event_id OR
				(b.head_event_id = e.event_id AND s.subscription_ordinal > b.fanout_cursor AND s.subscription_ordinal <= b.fanout_end)
			)
		  )
		  AND NOT (
			s.backfill_end > 0 AND e.event_id > s.backfill_cursor AND e.event_id <= s.backfill_end
		  )
	`, orgID).Scan(&violations)
	if err != nil {
		return 0, err
	}
	return violations, tx.Commit(ctx)
}

func assertPrototypeCompletenessInvariant(t *testing.T, pool *pgxpool.Pool, orgID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	violations, err := checkPrototypeCompletenessInvariant(ctx, pool, orgID)
	if err != nil {
		t.Fatalf("invariant check SQL error: %v", err)
	}
	if violations != 0 {
		t.Fatalf("Completeness Invariant I1 violated: %d uncovered (event, subscription) pairs for org %s", violations, orgID)
	}
}

func protoAppend(t *testing.T, pool *pgxpool.Pool, key AggregateKey, expected int64, commit string, events ...Event) []EventEnvelope {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, tx)
	got, err := fixtureStore().AppendWithinTx(ctx, tx, key, ExpectedVersion(expected),
		EventMetadata{CommitID: commit, CommandID: "cmd-" + commit, ActorID: "admin_A"}, events)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return got
}

func protoCount(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var n int
	if err := pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// ============================================================================
// DETERMINISTIC POSTGRESQL 16 TEST MATRIX
// ============================================================================

// TestProto_01: Outbox + Discovery atomicity (COMMIT vs ROLLBACK) & canonical metadata.
func TestProto_01_OutboxTriggerAtomicityAndCanonicalMetadata(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool
	key := fixtureKey("proto-atomicity")

	txRollback, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, txRollback)
	if _, err := fixtureStore().AppendWithinTx(ctx, txRollback, key, 0,
		EventMetadata{CommitID: "c-rb", CommandID: "cmd-rb", ActorID: "admin_A"},
		[]Event{invite("reader")}); err != nil {
		t.Fatal(err)
	}
	if err := txRollback.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if got := protoCount(t, pool, `SELECT COUNT(*) FROM es_proto_discovery_queue`); got != 0 {
		t.Fatalf("rolled-back append leaked into discovery queue: %d", got)
	}

	committed := protoAppend(t, pool, key, 0, "c-ok",
		invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})

	matched := protoCount(t, pool, `SELECT COUNT(*)
		FROM es_proto_discovery_queue q
		JOIN es_stored_events e ON e.event_id = q.event_id
		JOIN es_outbox o ON o.event_id = q.event_id
		WHERE q.org_id = e.org_id AND q.event_type = e.event_type AND e.org_id = $1`,
		key.OrganizationID)
	if matched != len(committed) {
		t.Fatalf("canonical outbox/discovery metadata mismatch: matched=%d want=%d", matched, len(committed))
	}
}

// TestProto_02: Exact PK delete preserves late lower-ID commit landing mid-fanout.
func TestProto_02_ExactDeletePreservesLateLowerIDCommit(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool
	org := "org_A"

	if _, err := protoRegisterSubscription(ctx, pool, org, "r1", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}
	if _, err := protoRegisterSubscription(ctx, pool, org, "r2", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}

	txLate, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, txLate)
	lateEnvs, err := fixtureStore().AppendWithinTx(ctx, txLate, fixtureKey("proto-late-1"), 0,
		EventMetadata{CommitID: "c-late-1", CommandID: "cmd-late-1", ActorID: "admin_A"},
		[]Event{invite("late")})
	if err != nil {
		t.Fatal(err)
	}
	lateID := lateEnvs[0].EventID

	highEnvs := protoAppend(t, pool, fixtureKey("proto-high-2"), 0, "c-high-2", invite("high"))
	highID := highEnvs[0].EventID
	if lateID >= highID {
		t.Fatalf("expected lateID (%d) < highID (%d)", lateID, highID)
	}

	step1, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 1,
		MaxDeliveries:    1,
		TxTimeout:        5 * time.Second,
		BeforeDelete: func(context.Context, pgx.Tx) error {
			return txLate.Commit(ctx)
		},
	})
	if err != nil || step1.EventID != highID || step1.EventCompleted {
		t.Fatalf("unexpected step 1: %+v err=%v", step1, err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)

	step2, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 1,
		MaxDeliveries:    1,
		TxTimeout:        5 * time.Second,
	})
	if err != nil || step2.EventID != highID || !step2.EventCompleted {
		t.Fatalf("unexpected step 2: %+v err=%v", step2, err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)

	step3, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 10,
		MaxDeliveries:    10,
		TxTimeout:        5 * time.Second,
	})
	if err != nil || step3.EventID != lateID || !step3.EventCompleted {
		t.Fatalf("late lower-ID event lost or skipped: %+v err=%v", step3, err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)

	if deliveries := protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries`); deliveries != 4 {
		t.Fatalf("expected 4 total deliveries, got %d", deliveries)
	}
	// Late lower ID commits immediately before a terminal exact ACK.
	lateTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, lateTx)
	lateB, err := fixtureStore().AppendWithinTx(ctx, lateTx, fixtureKey("proto-late-b"), 0, EventMetadata{CommitID: "c-late-b", CommandID: "cmd-late-b", ActorID: "admin_A"}, []Event{invite("late-b")})
	if err != nil {
		t.Fatal(err)
	}
	highB := protoAppend(t, pool, fixtureKey("proto-high-b"), 0, "c-high-b", invite("high-b"))[0]
	if lateB[0].EventID >= highB.EventID {
		t.Fatal("expected inverted ids")
	}
	term, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{MaxSubscriptions: 10, MaxDeliveries: 10, TxTimeout: 5 * time.Second, BeforeDelete: func(c context.Context, _ pgx.Tx) error { return lateTx.Commit(c) }})
	if err != nil || term.EventID != highB.EventID || !term.EventCompleted {
		t.Fatalf("terminal ACK: %+v %v", term, err)
	}
	if protoCount(t, pool, `SELECT COUNT(*) FROM es_proto_discovery_queue WHERE event_id=$1`, lateB[0].EventID) != 1 {
		t.Fatal("exact ACK removed unread event")
	}
	next, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{MaxSubscriptions: 10, MaxDeliveries: 10, TxTimeout: 5 * time.Second})
	if err != nil || next.EventID != lateB[0].EventID || !next.EventCompleted {
		t.Fatalf("late event: %+v %v", next, err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)
}

// TestProto_03: Sustained chained heads with late lower-ID commit DURING active partial head.
func TestProto_03_SustainedChainedHeadsWithLateLowerID(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool
	org := "org_A"

	for i := 1; i <= 3; i++ {
		if _, err := protoRegisterSubscription(ctx, pool, org, fmt.Sprintf("sub-%d", i), []string{"MembershipInvited"}); err != nil {
			t.Fatal(err)
		}
	}

	// Open writer holds lowest event_id.
	txLowest, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, txLowest)
	lowEnv, err := fixtureStore().AppendWithinTx(ctx, txLowest, fixtureKey("chain-low"), 0,
		EventMetadata{CommitID: "c-chain-low", CommandID: "cmd-chain-low", ActorID: "admin_A"},
		[]Event{invite("low")})
	if err != nil {
		t.Fatal(err)
	}
	lowID := lowEnv[0].EventID

	// Continuously append newer higher-ID events while stepping fan-out (1 sub per tick).
	// On round 2, commit lowID DURING active partial head (subTick == 0) while more high events arrive.
	for round := 1; round <= 5; round++ {
		protoAppend(t, pool, fixtureKey(fmt.Sprintf("chain-high-%d", round)), 0,
			fmt.Sprintf("c-chain-high-%d", round), invite("high"))

		for subTick := 0; subTick < 3; subTick++ {
			rep, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
				MaxSubscriptions: 1,
				MaxDeliveries:    1,
				TxTimeout:        5 * time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			if round == 2 && subTick == 0 {
				if rep.EventCompleted {
					t.Fatal("expected partial head on subTick 0")
				}
				if err := txLowest.Commit(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if round == 3 && rep.EventID != lowID {
				t.Fatalf("expected late low ID on first next head, tick=%d got=%d want=%d", subTick, rep.EventID, lowID)
			}
			if subTick == 2 && !rep.EventCompleted {
				t.Fatalf("round %d: head event did not complete on 3rd tick: %+v", round, rep)
			}
			assertPrototypeCompletenessInvariant(t, pool, org)
		}
	}

	// lowID must already be discovered immediately after round 2 finished its head,
	// BEFORE draining rounds 3, 4, 5!
	lowDeliveries := protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE event_id = $1`, lowID)
	if lowDeliveries != 3 {
		t.Fatalf("single-head MIN(event_id) starved lowID (%d): deliveries=%d want=3", lowID, lowDeliveries)
	}
}

// TestProto_04: Both Tenant Barrier orderings (T_reg first vs T_discovery first) with deterministic lock wait.
func protoWaitBackendBlockedBy(c context.Context, pool *pgxpool.Pool, waiter, holder uint32) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var blocked bool
		if err := pool.QueryRow(c, `SELECT $2::int = ANY(pg_catalog.pg_blocking_pids($1::int))`, int32(waiter), int32(holder)).Scan(&blocked); err != nil {
			return err
		}
		if blocked {
			return nil
		}
		select {
		case <-c.Done():
			return c.Err()
		case <-ticker.C:
		}
	}
}
func protoAwait[T any](t *testing.T, c context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-c.Done():
		t.Fatal(c.Err())
		var zero T
		return zero
	}
}
func protoHold(c context.Context, release <-chan struct{}) error {
	select {
	case <-release:
		return nil
	case <-c.Done():
		return c.Err()
	}
}
func TestProto_04_TenantBarrierBothOrderingsAndLockWait(t *testing.T) {
	for _, regFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("RegFirst_%v", regFirst), func(t *testing.T) {
			f := newProtoFixture(t)
			pool := f.pool
			org := "org_A"
			c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			var wg sync.WaitGroup
			defer func() { cancel(); wg.Wait() }()
			if _, err := protoRegisterSubscription(c, pool, org, "r1", []string{"MembershipInvited"}); err != nil {
				t.Fatal(err)
			}
			regPID := make(chan uint32, 1)
			discPID := make(chan uint32, 1)
			ceiling := make(chan int64, 1)
			held := make(chan struct{}, 1)
			release := make(chan struct{})
			type regResult struct {
				sub protoSubscription
				err error
			}
			type discResult struct {
				rep protoFanOutReport
				err error
			}
			regDone := make(chan regResult, 1)
			discDone := make(chan discResult, 1)
			runReg := func() {
				wg.Add(1)
				go func() {
					defer wg.Done()
					sub, err := protoRegisterWithHooks(c, pool, org, "r2", []string{"MembershipInvited"}, protoRegisterHooks{
						AfterBegin: func(_ context.Context, tx pgx.Tx) error { regPID <- tx.Conn().PgConn().PID(); return nil },
						AfterCeiling: func(c context.Context, _ pgx.Tx, h int64) error {
							ceiling <- h
							if regFirst {
								return protoHold(c, release)
							}
							return nil
						},
					})
					regDone <- regResult{sub, err}
				}()
			}
			runDisc := func() {
				wg.Add(1)
				go func() {
					defer wg.Done()
					rep, err := protoDiscoverOneStep(c, pool, org, protoFanOutBudget{MaxSubscriptions: 10, MaxDeliveries: 10, TxTimeout: 10 * time.Second,
						AfterBegin: func(_ context.Context, tx pgx.Tx) error { discPID <- tx.Conn().PgConn().PID(); return nil },
						BeforeDelete: func(c context.Context, _ pgx.Tx) error {
							held <- struct{}{}
							if !regFirst {
								return protoHold(c, release)
							}
							return nil
						},
					})
					discDone <- discResult{rep, err}
				}()
			}
			var ev EventEnvelope
			if regFirst {
				runReg()
				holder := protoAwait(t, c, regPID)
				if h := protoAwait(t, c, ceiling); h != 0 {
					t.Fatalf("expected empty history, got %d", h)
				}
				ev = protoAppend(t, pool, fixtureKey("reg-first"), 0, "reg-first", invite("reader"))[0]
				runDisc()
				waiter := protoAwait(t, c, discPID)
				if err := protoWaitBackendBlockedBy(c, pool, waiter, holder); err != nil {
					t.Fatal(err)
				}
			} else {
				ev = protoAppend(t, pool, fixtureKey("disc-first"), 0, "disc-first", invite("reader"))[0]
				runDisc()
				holder := protoAwait(t, c, discPID)
				protoAwait(t, c, held)
				runReg()
				waiter := protoAwait(t, c, regPID)
				if err := protoWaitBackendBlockedBy(c, pool, waiter, holder); err != nil {
					t.Fatal(err)
				}
			}
			close(release)
			rr := protoAwait(t, c, regDone)
			dr := protoAwait(t, c, discDone)
			if rr.err != nil || dr.err != nil || !dr.rep.EventCompleted || dr.rep.EventID != ev.EventID {
				t.Fatalf("real transaction paths failed: reg=%+v disc=%+v", rr, dr)
			}
			if regFirst {
				if rr.sub.BackfillEnd != 0 || dr.rep.InsertedDeliveries != 2 || protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE event_id=$1 AND reactor='r2'`, ev.EventID) != 1 {
					t.Fatal("registration-first lost live delivery")
				}
			} else {
				if rr.sub.BackfillEnd < ev.EventID || dr.rep.InsertedDeliveries != 1 || protoCount(t, pool, `SELECT COUNT(*) FROM es_proto_discovery_queue WHERE event_id=$1`, ev.EventID) != 0 || protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE event_id=$1 AND reactor='r2'`, ev.EventID) != 0 {
					t.Fatal("discovery-first did not establish historical obligation")
				}
				bf, err := protoBackfillStep(c, pool, org, "r2", protoBackfillBudget{MaxScanRows: 10, MaxDeliveries: 10, TxTimeout: 5 * time.Second})
				if err != nil || !bf.Completed || protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE event_id=$1 AND reactor='r2'`, ev.EventID) != 1 {
					t.Fatalf("historical coverage: %+v %v", bf, err)
				}
			}
			assertPrototypeCompletenessInvariant(t, pool, org)
		})
	}
}

// TestProto_05: Frozen ordinal cohort with lexical insertion & negative missing-backfill check.
func TestProto_05_FrozenOrdinalCohortAndInvariantNegativeCheck(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool
	org := "org_A"

	if _, err := protoRegisterSubscription(ctx, pool, org, "r-alpha", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}
	if _, err := protoRegisterSubscription(ctx, pool, org, "r-zeta", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}

	e1 := protoAppend(t, pool, fixtureKey("cohort-e1"), 0, "c-cohort-e1", invite("one"))[0]

	// Step 1 freezes fanout_end = 2 and processes r-alpha (ordinal 1).
	rep1, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 1, MaxDeliveries: 1, TxTimeout: 5 * time.Second,
	})
	if err != nil || rep1.EventCompleted || rep1.RemainingCohortSpan != 1 {
		t.Fatalf("step 1 unexpected: %+v err=%v", rep1, err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)

	// Register r-beta lexically inside ["r-alpha", "r-zeta"], receiving ordinal 3 > fanout_end=2.
	subBeta, err := protoRegisterSubscription(ctx, pool, org, "r-beta", []string{"MembershipInvited"})
	if err != nil || subBeta.Ordinal != 3 || subBeta.BackfillEnd != e1.EventID {
		t.Fatalf("unexpected r-beta registration: %+v err=%v", subBeta, err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)

	// Negative test: artificially erase r-beta's backfill obligation while e1 is still
	// at sticky head with fanout_end = 2. Invariant I1 MUST detect the uncovered pair!
	txTamper, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, txTamper)
	if _, err := txTamper.Exec(ctx, `UPDATE es_proto_subscriptions SET backfill_cursor = 0, backfill_end = 0 WHERE org_id = $1 AND reactor = 'r-beta'`, org); err != nil {
		t.Fatal(err)
	}
	if err := txTamper.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	violations, err := checkPrototypeCompletenessInvariant(ctx, pool, org)
	if err != nil || violations != 1 {
		t.Fatalf("expected exactly 1 invariant violation when backfill obligation erased for ordinal > fanout_end, got violations=%d err=%v", violations, err)
	}

	// Restore r-beta's backfill obligation and finish frozen cohort [1..2].
	txRestore, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, txRestore)
	if _, err := txRestore.Exec(ctx, `UPDATE es_proto_subscriptions SET backfill_cursor = 0, backfill_end = $2 WHERE org_id = $1 AND reactor = 'r-beta'`, org, e1.EventID); err != nil {
		t.Fatal(err)
	}
	if err := txRestore.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)

	rep2, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 1, MaxDeliveries: 1, TxTimeout: 5 * time.Second,
	})
	if err != nil || !rep2.EventCompleted || rep2.RemainingCohortSpan != 0 {
		t.Fatalf("step 2 did not terminate frozen cohort: %+v err=%v", rep2, err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)

	if _, err := protoBackfillStep(ctx, pool, org, "r-beta", protoBackfillBudget{
		MaxScanRows: 10, MaxDeliveries: 10, TxTimeout: 5 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)
}

// TestProto_06: Writer starts before registration (gets low ID) and commits after backfill finishes.
func TestProto_06_WriterStartsBeforeRegCommitsAfterBackfill(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool
	org := "org_A"

	txEarly, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, txEarly)
	earlyEnv, err := fixtureStore().AppendWithinTx(ctx, txEarly, fixtureKey("early-writer"), 0,
		EventMetadata{CommitID: "c-early", CommandID: "cmd-early", ActorID: "admin_A"},
		[]Event{invite("early")})
	if err != nil {
		t.Fatal(err)
	}
	earlyID := earlyEnv[0].EventID

	laterEnv := protoAppend(t, pool, fixtureKey("later-writer"), 0, "c-later", invite("later"))[0]
	if earlyID >= laterEnv.EventID {
		t.Fatal("expected earlyID < laterID")
	}

	sub, err := protoRegisterSubscription(ctx, pool, org, "r-late-catch", []string{"MembershipInvited"})
	if err != nil || sub.BackfillEnd != laterEnv.EventID {
		t.Fatalf("unexpected sub: %+v err=%v", sub, err)
	}
	bf, err := protoBackfillStep(ctx, pool, org, "r-late-catch", protoBackfillBudget{
		MaxScanRows: 100, MaxDeliveries: 100, TxTimeout: 5 * time.Second,
	})
	if err != nil || !bf.Completed {
		t.Fatalf("backfill did not complete: %+v err=%v", bf, err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)

	if err := txEarly.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)

	for i := 0; i < 4; i++ {
		rep, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
			MaxSubscriptions: 10, MaxDeliveries: 10, TxTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		if rep.QueueEmpty {
			break
		}
	}
	assertPrototypeCompletenessInvariant(t, pool, org)

	if got := protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE reactor = 'r-late-catch' AND event_id = $1`, earlyID); got != 1 {
		t.Fatalf("early-started late-committed event lost: got %d want 1", got)
	}
}

// TestProto_07: Identical registration retry vs conflicting configuration.
func TestProto_07_RegistrationIdempotencyAndConflict(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool
	org := "org_A"

	protoAppend(t, pool, fixtureKey("idem-1"), 0, "c-idem-1", invite("one"))
	protoAppend(t, pool, fixtureKey("idem-2"), 0, "c-idem-2", invite("two"))

	first, err := protoRegisterSubscription(ctx, pool, org, "r-idem", []string{"MembershipActivated", "MembershipInvited"})
	if err != nil || first.Ordinal != 1 || first.BackfillEnd != 2 {
		t.Fatalf("first register failed: %+v err=%v", first, err)
	}

	step, err := protoBackfillStep(ctx, pool, org, "r-idem", protoBackfillBudget{
		MaxScanRows: 1, MaxDeliveries: 1, TxTimeout: 5 * time.Second,
	})
	if err != nil || step.Completed || step.RemainingSpan != 1 {
		t.Fatalf("partial backfill failed: %+v err=%v", step, err)
	}

	retry, err := protoRegisterSubscription(ctx, pool, org, "r-idem", []string{"MembershipInvited", "MembershipActivated", "MembershipInvited"})
	if err != nil || retry.Ordinal != first.Ordinal || retry.BackfillCursor != 1 || retry.BackfillEnd != 2 {
		t.Fatalf("idempotent retry altered subscription state: %+v err=%v", retry, err)
	}

	if _, err := protoRegisterSubscription(ctx, pool, org, "r-idem", []string{"MembershipInvited"}); !errors.Is(err, ErrSubscriptionConflict) {
		t.Fatalf("conflicting registration did not fail closed: %v", err)
	}
}

// TestProto_08: Pre-capture historical events before trigger installation + tenant isolation.
func TestProto_08_PreCaptureHistoricalBackfillAndTenantIsolation(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool

	// Drop trigger temporarily to insert pre-capture historical events.
	if err := f.dropCaptureTrigger(ctx); err != nil {
		t.Fatal(err)
	}
	keyA := fixtureKey("pre-cap-a")
	keyB := AggregateKey{OrganizationID: "org_B", AggregateType: keyA.AggregateType, AggregateID: "pre-cap-b"}
	evA1 := protoAppend(t, pool, keyA, 0, "c-pre-a1", invite("reader"))[0]
	protoAppend(t, pool, keyB, 0, "c-pre-b1", invite("foreign"))
	evA2 := protoAppend(t, pool, keyA, 1, "c-pre-a2", Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})[0]

	if err := f.installCaptureTrigger(ctx); err != nil {
		t.Fatal(err)
	}

	subA, err := protoRegisterSubscription(ctx, pool, "org_A", "r-hist", []string{"MembershipInvited"})
	if err != nil || subA.BackfillEnd != evA2.EventID {
		t.Fatalf("unexpected subA: %+v err=%v", subA, err)
	}

	finished := false
	for step := 0; step < 10; step++ {
		bf, err := protoBackfillStep(ctx, pool, "org_A", "r-hist", protoBackfillBudget{
			MaxScanRows: 1, MaxDeliveries: 1, TxTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		assertPrototypeCompletenessInvariant(t, pool, "org_A")
		if bf.Completed {
			finished = true
			break
		}
	}

	if !finished {
		t.Fatal("historical backfill did not finish within budget")
	}
	if count := protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE reactor = 'r-hist'`); count != 1 {
		t.Fatalf("expected exactly 1 historical delivery, got %d", count)
	}
	if count := protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE reactor = 'r-hist' AND event_id = $1`, evA1.EventID); count != 1 {
		t.Fatalf("expected evA1 delivered, got %d", count)
	}
}

// TestProto_09: Exact-budget terminal pages, empty queue, and zero-subscriber events.
func TestProto_09_ExactBudgetTerminalPagesAndEmptyQueue(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool
	org := "org_A"

	emptyRep, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 5, MaxDeliveries: 5, TxTimeout: 5 * time.Second,
	})
	if err != nil || !emptyRep.QueueEmpty || emptyRep.EventCompleted {
		t.Fatalf("empty queue report invalid: %+v err=%v", emptyRep, err)
	}

	eNoSub := protoAppend(t, pool, fixtureKey("no-sub"), 0, "c-no-sub", invite("nobody"))[0]
	noSubRep, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 5, MaxDeliveries: 5, TxTimeout: 5 * time.Second,
	})
	if err != nil || noSubRep.EventID != eNoSub.EventID || !noSubRep.EventCompleted || noSubRep.InsertedDeliveries != 0 {
		t.Fatalf("zero-subscriber event did not complete cleanly: %+v err=%v", noSubRep, err)
	}

	if _, err := protoRegisterSubscription(ctx, pool, org, "r-exact-1", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}
	if _, err := protoRegisterSubscription(ctx, pool, org, "r-exact-2", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}
	eExact := protoAppend(t, pool, fixtureKey("exact-budget"), 0, "c-exact", invite("exact"))[0]
	exactRep, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 2, MaxDeliveries: 2, TxTimeout: 5 * time.Second,
	})
	if err != nil || exactRep.EventID != eExact.EventID || !exactRep.EventCompleted || exactRep.InsertedDeliveries != 2 {
		t.Fatalf("exact budget boundary failed to complete on single step: %+v err=%v", exactRep, err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)
}

// TestProto_10: Separate rollback recovery and physical COMMIT with lost client ACK.
func TestProto_10_RollbackAndCommittedLostAckRecovery(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool
	org := "org_A"

	if _, err := protoRegisterSubscription(ctx, pool, org, "r-rec-1", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}
	if _, err := protoRegisterSubscription(ctx, pool, org, "r-rec-2", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}
	ev := protoAppend(t, pool, fixtureKey("recovery-ev"), 0, "c-rec", invite("reader"))[0]

	// Case A: Rollback before COMMIT -> zero tentative progress leaked.
	injectedErr := errors.New("simulated pre-commit failure")
	repRollback, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 1,
		MaxDeliveries:    1,
		TxTimeout:        5 * time.Second,
		BeforeCommit: func(context.Context, pgx.Tx) error {
			return injectedErr
		},
	})
	if !errors.Is(err, injectedErr) || repRollback != (protoFanOutReport{}) {
		t.Fatalf("rollback leaked tentative report: rep=%+v err=%v", repRollback, err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)
	if qCount := protoCount(t, pool, `SELECT COUNT(*) FROM es_proto_discovery_queue WHERE event_id = $1`, ev.EventID); qCount != 1 {
		t.Fatalf("rolled-back discovery deleted queue row: count=%d", qCount)
	}
	if dCount := protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE event_id = $1`, ev.EventID); dCount != 0 {
		t.Fatalf("rolled-back discovery leaked deliveries: count=%d", dCount)
	}

	// Case B: actual COMMIT followed by injected lost acknowledgment.
	lostAck := errors.New("synthetic lost ACK after committed transaction")
	var commitPID uint32
	committed := false
	step1, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 1, MaxDeliveries: 1, TxTimeout: 5 * time.Second,
		CommitFunc: func(c context.Context, tx pgx.Tx) error {
			commitPID = tx.Conn().PgConn().PID()
			if err := tx.Commit(c); err != nil {
				return err
			}
			committed = true
			return lostAck
		},
	})
	if !committed || !errors.Is(err, ErrDiscoveryCommitUnknown) || step1 != (protoFanOutReport{}) {
		t.Fatalf("lost ACK not exercised: committed=%v report=%+v err=%v", committed, step1, err)
	}
	// Acquire two connections so one necessarily differs from commitPID.
	verifyCtx, cancelVerify := context.WithTimeout(ctx, 5*time.Second)
	defer cancelVerify()
	a, err := pool.Acquire(verifyCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Release()
	b, err := pool.Acquire(verifyCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	verify := a
	if a.Conn().PgConn().PID() == commitPID {
		verify = b
	}
	if verify.Conn().PgConn().PID() == commitPID {
		t.Fatal("not independent backend")
	}
	var h, c, e int64
	if err := verify.QueryRow(verifyCtx, `SELECT head_event_id,fanout_cursor,fanout_end FROM es_proto_tenant_barriers WHERE org_id=$1`, org).Scan(&h, &c, &e); err != nil || h != ev.EventID || c != 1 || e != 2 {
		t.Fatalf("lost ACK durable state: %d/%d/%d err=%v", h, c, e, err)
	}

	// Simulate caller unaware of step 1 outcome retrying discovery:
	step2, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 1, MaxDeliveries: 1, TxTimeout: 5 * time.Second,
	})
	if err != nil || !step2.EventCompleted || step2.InsertedDeliveries != 1 {
		t.Fatalf("post-commit recovery step 2 failed: %+v err=%v", step2, err)
	}
	assertPrototypeCompletenessInvariant(t, pool, org)
	if dCount := protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE event_id = $1`, ev.EventID); dCount != 2 {
		t.Fatalf("recovery did not produce exact 2 deliveries: got %d", dCount)
	}
}

// TestProto_11: End-to-end integration with existing Reactor delivery kernel.
func TestProto_11_IntegrationWithExistingReactorKernel(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool
	org := "org_A"

	if _, err := protoRegisterSubscription(ctx, pool, org, "kernel-reactor", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}
	ev := protoAppend(t, pool, fixtureKey("kernel-int"), 0, "c-kernel", invite("operator"))[0]

	if _, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 10, MaxDeliveries: 10, TxTimeout: 5 * time.Second,
	}); err != nil {
		t.Fatal(err)
	}

	wantKey, err := ReactorIdempotencyKey(org, "kernel-reactor", ev.EventID)
	if err != nil {
		t.Fatal(err)
	}
	delivered := 0
	worker := Reactor{
		Name:                     "kernel-reactor",
		OrganizationID:           org,
		EventTypes:               []string{"MembershipInvited"},
		Store:                    fixtureStore(),
		DisableHistoricalSeeding: true,
		HandleDelivery: func(_ context.Context, got EventEnvelope, d ReactorDelivery) error {
			if got.EventID != ev.EventID || d.IdempotencyKey != wantKey {
				return fmt.Errorf("idempotency key or envelope mismatch: got=%s want=%s", d.IdempotencyKey, wantKey)
			}
			delivered++
			return nil
		},
	}
	rep, err := worker.TickOnce(ctx, pool)
	if err != nil || !rep.Delivered || delivered != 1 {
		t.Fatalf("existing reactor kernel failed to deliver prototype-seeded row: %+v err=%v", rep, err)
	}
	var status string
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT status,attempts FROM es_reactor_deliveries WHERE reactor='kernel-reactor' AND event_id=$1`, ev.EventID).Scan(&status, &attempts); err != nil || status != "delivered" || attempts != 1 {
		t.Fatalf("durable delivery: %s %d %v", status, attempts, err)
	}
	if protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_seed_cursors`) != 0 {
		t.Fatal("legacy seeding touched")
	}
}

// TestProto_12: Negative integrity checks (corrupt queue metadata, missing sticky head, exact ACK mismatch).
func TestProto_12_NegativeCanonicalAndExactAckIntegrity(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool
	org := "org_A"

	if rep, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{}); !errors.Is(err, ErrInvalidEvent) || rep != (protoFanOutReport{}) {
		t.Fatal("zero discovery budget accepted")
	}
	if rep, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{MaxSubscriptions: protoMaxSubsPerStep + 1, MaxDeliveries: 1, TxTimeout: time.Second}); !errors.Is(err, ErrInvalidEvent) || rep != (protoFanOutReport{}) {
		t.Fatal("oversized discovery budget accepted")
	}
	if rep, err := protoBackfillStep(ctx, pool, org, "r", protoBackfillBudget{MaxScanRows: protoMaxBackfillRows + 1, MaxDeliveries: 1, TxTimeout: time.Second}); !errors.Is(err, ErrInvalidEvent) || rep != (protoBackfillReport{}) {
		t.Fatal("oversized backfill budget accepted")
	}

	if _, err := protoRegisterSubscription(ctx, pool, org, "r-neg", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}
	ev := protoAppend(t, pool, fixtureKey("neg-ev"), 0, "c-neg", invite("reader"))[0]

	// 1. Corrupt queue event_type so it diverges from canonical es_stored_events.
	if _, err := pool.Exec(ctx, `UPDATE es_proto_discovery_queue SET event_type = 'ForgedEventType' WHERE event_id = $1`, ev.EventID); err != nil {
		t.Fatal(err)
	}
	if _, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 5, MaxDeliveries: 5, TxTimeout: 5 * time.Second,
	}); !errors.Is(err, ErrDiscoveryIntegrity) {
		t.Fatalf("corrupt queue event_type not rejected: %v", err)
	}
	// Restore queue metadata.
	if _, err := pool.Exec(ctx, `UPDATE es_proto_discovery_queue SET event_type = 'MembershipInvited' WHERE event_id = $1`, ev.EventID); err != nil {
		t.Fatal(err)
	}

	// 2. Exact ACK failure: delete queue row inside BeforeDelete hook so DELETE affects 0 rows.
	if _, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 5,
		MaxDeliveries:    5,
		TxTimeout:        5 * time.Second,
		BeforeDelete: func(c context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(c, `DELETE FROM es_proto_discovery_queue WHERE event_id = $1`, ev.EventID)
			return err
		},
	}); !errors.Is(err, ErrDiscoveryIntegrity) {
		t.Fatalf("exact ACK 0-row delete not rejected: %v", err)
	}

	if protoCount(t, pool, `SELECT COUNT(*) FROM es_proto_discovery_queue WHERE event_id=$1`, ev.EventID) != 1 || protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE event_id=$1`, ev.EventID) != 0 {
		t.Fatal("exact ACK failure did not roll back queue and deliveries")
	}
	// 3. Missing sticky head: barrier points to non-existent event_id.
	if _, err := pool.Exec(ctx, `UPDATE es_proto_tenant_barriers SET head_event_id = 999999, fanout_cursor = 0, fanout_end = 1 WHERE org_id = $1`, org); err != nil {
		t.Fatal(err)
	}
	if _, err := protoDiscoverOneStep(ctx, pool, org, protoFanOutBudget{
		MaxSubscriptions: 5, MaxDeliveries: 5, TxTimeout: 5 * time.Second,
	}); !errors.Is(err, ErrDiscoveryIntegrity) {
		t.Fatalf("missing sticky head not rejected: %v", err)
	}
}

// TestProto_13: Concurrent writers + discovery + registrations under -race with exact pairwise verification.
func TestProto_13_ConcurrentStressAndPairwiseVerification(t *testing.T) {
	ctx, cancelTestScope := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancelTestScope()
	f := newProtoFixture(t)
	pool := f.pool
	org := "org_A"

	testCtx, cancelTest := context.WithTimeout(ctx, 30*time.Second)
	defer cancelTest()

	if _, err := protoRegisterSubscription(testCtx, pool, org, "base-sub", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 64)

	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rbTx, err := pool.Begin(testCtx)
			if err != nil {
				errCh <- err
				return
			}
			_, err = fixtureStore().AppendWithinTx(testCtx, rbTx, fixtureKey(fmt.Sprintf("stress-rollback-%d", w)), 0, EventMetadata{CommitID: fmt.Sprintf("stress-rb-%d", w), CommandID: fmt.Sprintf("cmd-rb-%d", w), ActorID: "admin_A"}, []Event{invite("rolled-back")})
			if err != nil {
				rollbackOwnedTx(testCtx, rbTx)
				errCh <- err
				return
			}
			if err := rbTx.Rollback(testCtx); err != nil {
				errCh <- err
				return
			}

			for i := 0; i < 5; i++ {
				key := fixtureKey(fmt.Sprintf("stress-%d-%d", w, i))
				tx, err := pool.Begin(testCtx)
				if err != nil {
					errCh <- err
					return
				}
				_, err = fixtureStore().AppendWithinTx(testCtx, tx, key, 0,
					EventMetadata{CommitID: fmt.Sprintf("c-st-%d-%d", w, i), CommandID: fmt.Sprintf("cmd-st-%d-%d", w, i), ActorID: "admin_A"},
					[]Event{invite("member")})
				if err != nil {
					_ = tx.Rollback(testCtx)
					errCh <- err
					return
				}
				if err := tx.Commit(testCtx); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}

	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			for i := 0; i < 3; i++ {
				name := fmt.Sprintf("dyn-sub-%d-%d", r, i)
				if _, err := protoRegisterSubscription(testCtx, pool, org, name, []string{"MembershipInvited"}); err != nil {
					errCh <- err
					return
				}
			}
		}(r)
	}

	for d := 0; d < 3; d++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if _, err := protoDiscoverOneStep(testCtx, pool, org, protoFanOutBudget{
					MaxSubscriptions: 2, MaxDeliveries: 2, TxTimeout: 5 * time.Second,
				}); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			for _, sub := range []string{"base-sub", "dyn-sub-0-0", "dyn-sub-0-1", "dyn-sub-0-2", "dyn-sub-1-0", "dyn-sub-1-1", "dyn-sub-1-2"} {
				if _, err := protoBackfillStep(testCtx, pool, org, sub, protoBackfillBudget{MaxScanRows: 8, MaxDeliveries: 8, TxTimeout: 5 * time.Second}); err != nil && !errors.Is(err, pgx.ErrNoRows) {
					errCh <- err
					return
				}
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent execution error: %v", err)
	}

	// Bounded drain of discovery queue.
	const maxDrainSteps = 500
	drained := false
	for step := 0; step < maxDrainSteps; step++ {
		rep, err := protoDiscoverOneStep(testCtx, pool, org, protoFanOutBudget{
			MaxSubscriptions: 16, MaxDeliveries: 16, TxTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		if rep.QueueEmpty {
			drained = true
			break
		}
	}
	if !drained {
		t.Fatalf("discovery queue did not drain within %d steps", maxDrainSteps)
	}

	// Bounded drain of all subscription backfills.
	subs := []string{"base-sub", "dyn-sub-0-0", "dyn-sub-0-1", "dyn-sub-0-2", "dyn-sub-1-0", "dyn-sub-1-1", "dyn-sub-1-2"}
	for _, subName := range subs {
		bfDone := false
		for step := 0; step < maxDrainSteps; step++ {
			bf, err := protoBackfillStep(testCtx, pool, org, subName, protoBackfillBudget{
				MaxScanRows: 16, MaxDeliveries: 16, TxTimeout: 5 * time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
			if bf.Completed {
				bfDone = true
				break
			}
		}
		if !bfDone {
			t.Fatalf("backfill for %s did not complete within %d steps", subName, maxDrainSteps)
		}
	}

	assertPrototypeCompletenessInvariant(t, pool, org)
	if protoCount(t, pool, `SELECT COUNT(*) FROM es_stored_events`) != 20 || protoCount(t, pool, `SELECT COUNT(*) FROM es_proto_subscriptions`) != 7 || protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries`) != 140 {
		t.Fatal("unexpected input/output cardinality")
	}
	// Verify exact pairwise Cartesian product of (all 20 events x all 7 subscriptions).
	var missingPairs, extraPairs int
	err := pool.QueryRow(testCtx, `WITH expected AS ( SELECT s.reactor, e.event_id FROM es_stored_events e CROSS JOIN es_proto_subscriptions s WHERE e.org_id = $1 AND s.org_id = $1 ) SELECT (SELECT COUNT(*) FROM expected x WHERE NOT EXISTS (SELECT 1 FROM es_reactor_deliveries d WHERE d.reactor = x.reactor AND d.event_id = x.event_id)), (SELECT COUNT(*) FROM es_reactor_deliveries d WHERE NOT EXISTS (SELECT 1 FROM expected x WHERE d.reactor = x.reactor AND d.event_id = x.event_id))`, org).Scan(&missingPairs, &extraPairs)
	if err != nil {
		t.Fatal(err)
	}
	if missingPairs != 0 || extraPairs != 0 {
		t.Fatalf("pairwise delivery set mismatch: missing=%d extra=%d", missingPairs, extraPairs)
	}
}

func TestProto_14_MixedTenantTypeAndOutboxEligibility(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f := newProtoFixture(t)
	pool := f.pool
	for _, org := range []string{"org_A", "org_B"} {
		if _, err := protoRegisterSubscription(ctx, pool, org, "same-name", []string{"MembershipInvited"}); err != nil {
			t.Fatal(err)
		}
	}
	a := protoAppend(t, pool, fixtureKey("mixed-a"), 0, "mixed-a", invite("reader"))[0]
	keyB := fixtureKey("mixed-b")
	keyB.OrganizationID = "org_B"
	b := protoAppend(t, pool, keyB, 0, "mixed-b", invite("reader"))[0]
	other := protoAppend(t, pool, fixtureKey("mixed-other"), 0, "mixed-other", Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})[0]
	var rawID int64
	if err := pool.QueryRow(ctx, `INSERT INTO es_stored_events (org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,payload,commit_id,event_ordinal,command_id,actor_id) VALUES ('org_A','OrganizationMembership','mixed-source-only',1,'MembershipInvited',1,'{}'::jsonb,'mixed-source-only',0,'mixed-source-only','admin_A') RETURNING event_id`).Scan(&rawID); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := protoDiscoverOneStep(ctx, pool, "org_A", protoFanOutBudget{MaxSubscriptions: 10, MaxDeliveries: 10, TxTimeout: 5 * time.Second}); err != nil {
			t.Fatal(err)
		}
	}
	if protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE event_id=$1`, a.EventID) != 1 || protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE event_id IN ($1,$2,$3)`, b.EventID, other.EventID, rawID) != 0 || protoCount(t, pool, `SELECT COUNT(*) FROM es_proto_discovery_queue WHERE event_id=$1 AND org_id='org_B'`, b.EventID) != 1 {
		t.Fatal("tenant/type/eligibility mismatch")
	}
	if _, err := protoRegisterSubscription(ctx, pool, "org_A", "history", []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}
	bf, err := protoBackfillStep(ctx, pool, "org_A", "history", protoBackfillBudget{MaxScanRows: 10, MaxDeliveries: 10, TxTimeout: 5 * time.Second})
	if err != nil || !bf.Completed {
		t.Fatalf("history: %+v %v", bf, err)
	}
	if protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE reactor='history' AND event_id=$1`, a.EventID) != 1 || protoCount(t, pool, `SELECT COUNT(*) FROM es_reactor_deliveries WHERE reactor='history' AND event_id<>$1`, a.EventID) != 0 {
		t.Fatal("history eligibility mismatch")
	}
	assertPrototypeCompletenessInvariant(t, pool, "org_A")
	assertPrototypeCompletenessInvariant(t, pool, "org_B")
}

// Independent backend verification after a physical COMMIT whose response was
// deliberately lost. Never infer success from the returned report.
func protoReadOtherBackend(t *testing.T, c context.Context, pool *pgxpool.Pool, commitPID uint32, check func(*pgxpool.Conn)) {
	t.Helper()
	a, err := pool.Acquire(c)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Release()
	if a.Conn().PgConn().PID() != commitPID {
		check(a)
		return
	}
	b, err := pool.Acquire(c)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	if b.Conn().PgConn().PID() == commitPID {
		t.Fatal("verification backend not independent")
	}
	check(b)
}

func TestProto_15_RegistrationAndBackfillLostAck(t *testing.T) {
	c, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f := newProtoFixture(t)
	pool := f.pool
	if err := f.dropCaptureTrigger(c); err != nil {
		t.Fatal(err)
	}
	events := protoAppend(t, pool, fixtureKey("lost-ack-history"), 0, "lost-ack-history", invite("reader"), invite("teacher"))
	if err := f.installCaptureTrigger(c); err != nil {
		t.Fatal(err)
	}
	var commitPID uint32
	commits := 0
	lost := func(c context.Context, tx pgx.Tx) error {
		commitPID = tx.Conn().PgConn().PID()
		if err := tx.Commit(c); err != nil {
			return err
		}
		commits++
		return errors.New("synthetic post-COMMIT lost response")
	}
	const org, name = "org_A", "lost-ack-sub"
	types := []string{"MembershipInvited"}
	// A failed pre-COMMIT registration may not leave an ordinal or row.
	rolled, err := protoRegisterWithHooks(c, pool, org, name, types, protoRegisterHooks{
		CommitFunc: func(context.Context, pgx.Tx) error { return errors.New("injected pre-commit failure") },
	})
	if !errors.Is(err, ErrDiscoveryCommitUnknown) || rolled.Ordinal != 0 || rolled.EventTypes != nil {
		t.Fatalf("registration rollback leaked report: %+v err=%v", rolled, err)
	}
	if protoCount(t, pool, "SELECT count(*) FROM es_proto_subscriptions") != 0 ||
		protoCount(t, pool, "SELECT count(*) FROM es_proto_tenant_barriers") != 0 {
		t.Fatal("registration rollback left durable state")
	}
	lostSub, err := protoRegisterWithHooks(c, pool, org, name, types, protoRegisterHooks{CommitFunc: lost})
	if !errors.Is(err, ErrDiscoveryCommitUnknown) || commits != 1 || lostSub.Ordinal != 0 || lostSub.EventTypes != nil {
		t.Fatalf("registration lost ACK not exercised: %+v err=%v", lostSub, err)
	}
	protoReadOtherBackend(t, c, pool, commitPID, func(conn *pgxpool.Conn) {
		var ordinal, cursor, end, next int64
		if err := conn.QueryRow(c, "SELECT s.subscription_ordinal,s.backfill_cursor,s.backfill_end,b.next_sub_ordinal FROM es_proto_subscriptions s JOIN es_proto_tenant_barriers b USING(org_id) WHERE s.org_id=$1 AND s.reactor=$2", org, name).
			Scan(&ordinal, &cursor, &end, &next); err != nil || ordinal != 1 || cursor != 0 || end != events[1].EventID || next != 2 {
			t.Fatalf("durable registration: %d/%d/%d/%d err=%v", ordinal, cursor, end, next, err)
		}
	})
	retry, err := protoRegisterSubscription(c, pool, org, name, types)
	if err != nil || retry.Ordinal != 1 || retry.BackfillEnd != events[1].EventID {
		t.Fatalf("registration retry changed immutable identity: %+v err=%v", retry, err)
	}
	if _, err := protoRegisterSubscription(c, pool, org, name, []string{"MembershipActivated"}); !errors.Is(err, ErrSubscriptionConflict) {
		t.Fatalf("conflicting retry: %v", err)
	}
	budget := protoBackfillBudget{MaxScanRows: 1, MaxDeliveries: 1, TxTimeout: 5 * time.Second}
	budget.CommitFunc = func(context.Context, pgx.Tx) error { return errors.New("injected pre-commit failure") }
	bf, err := protoBackfillStep(c, pool, org, name, budget)
	if !errors.Is(err, ErrDiscoveryCommitUnknown) || bf != (protoBackfillReport{}) ||
		protoCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1", name) != 0 {
		t.Fatalf("backfill rollback: %+v err=%v", bf, err)
	}
	var start int64
	if err := pool.QueryRow(c, "SELECT backfill_cursor FROM es_proto_subscriptions WHERE org_id=$1 AND reactor=$2", org, name).Scan(&start); err != nil || start != 0 {
		t.Fatalf("rolled back backfill cursor: %d err=%v", start, err)
	}
	budget.CommitFunc = lost
	for i, event := range events {
		rep, err := protoBackfillStep(c, pool, org, name, budget)
		if !errors.Is(err, ErrDiscoveryCommitUnknown) || rep != (protoBackfillReport{}) || commits != i+2 {
			t.Fatalf("backfill lost ACK %d: %+v err=%v", i, rep, err)
		}
		protoReadOtherBackend(t, c, pool, commitPID, func(conn *pgxpool.Conn) {
			var cursor, end int64
			var count, exact int
			if err := conn.QueryRow(c, "SELECT backfill_cursor,backfill_end,(SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$2),(SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$2 AND event_id=$3) FROM es_proto_subscriptions WHERE org_id=$1 AND reactor=$2", org, name, event.EventID).
				Scan(&cursor, &end, &count, &exact); err != nil || count != i+1 || exact != 1 {
				t.Fatalf("durable backfill %d: %d/%d count=%d exact=%d err=%v", i, cursor, end, count, exact, err)
			}
			if i == 0 && (cursor != event.EventID || end != events[1].EventID) ||
				i == 1 && (cursor != 0 || end != 0) {
				t.Fatalf("backfill cursor/ceiling mismatch %d/%d", cursor, end)
			}
		})
		assertPrototypeCompletenessInvariant(t, pool, org)
	}
	budget.CommitFunc = nil
	bf, err = protoBackfillStep(c, pool, org, name, budget)
	if err != nil || !bf.Completed || bf.InsertedDeliveries != 0 ||
		protoCount(t, pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1", name) != 2 {
		t.Fatalf("backfill retry duplicated progress: %+v err=%v", bf, err)
	}
	t.Log("ES_DISC_01_REGISTRATION_BACKFILL_LOST_ACK PASS")
}

func TestProto_16_SetupLostAckAndOwnershipCleanup(t *testing.T) {
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var commitPID uint32
	committed := false
	f, err := newProtoFixtureWithSetupCommit(t, func(c context.Context, tx pgx.Tx) error {
		commitPID = tx.Conn().PgConn().PID()
		if err := tx.Commit(c); err != nil {
			return err
		}
		committed = true
		return errors.New("synthetic setup lost ACK")
	})
	if !committed || !errors.Is(err, ErrDiscoveryCommitUnknown) {
		t.Fatalf("setup lost ACK not exercised: %v", err)
	}
	protoReadOtherBackend(t, c, f.pool, commitPID, func(conn *pgxpool.Conn) {
		var marker string
		if err := conn.QueryRow(c, "SELECT obj_description(oid,'pg_namespace') FROM pg_namespace WHERE nspname=$1", f.rawSchema).Scan(&marker); err != nil || marker != f.marker {
			t.Fatalf("committed ownership marker mismatch: %v", err)
		}
	})
	original := f.marker
	f.marker = "not-the-owner-marker"
	err = f.teardown(c)
	f.marker = original
	if err == nil {
		t.Fatal("cleanup accepted wrong owner marker")
	}
	if protoCount(t, f.pool, "SELECT count(*) FROM pg_namespace WHERE nspname=$1", f.rawSchema) != 1 {
		t.Fatal("mismatched cleanup removed schema")
	}
	if err := f.teardown(c); err != nil {
		t.Fatal(err)
	}
	if protoCount(t, f.pool, "SELECT count(*) FROM pg_namespace WHERE nspname=$1", f.rawSchema) != 0 {
		t.Fatal("owned schema survived teardown")
	}
	t.Log("ES_DISC_01_SETUP_LOST_ACK_CLEANUP PASS")
}

// The fixture owns the schema. Inject a missing candidate before the real
// presence check, not by rewriting the algorithm or its reported counters.
func protoOmitCandidate(t *testing.T, f *protoFixture, reactor string, id int64) func() {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := f.pool.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(c, tx)
	// Values are fixed test-owned reactor names and positive allocated IDs.
	if reactor != "omit-live-3" && reactor != "omit-history" || id <= 0 {
		t.Fatal("invalid injection target")
	}
	sql := fmt.Sprintf(`CREATE FUNCTION %[1]s.es_proto_omit_fn() RETURNS trigger
LANGUAGE plpgsql SECURITY INVOKER SET search_path=pg_catalog AS $$
BEGIN
 IF NEW.reactor = '%[2]s' AND NEW.event_id = %[3]d THEN RETURN NULL; END IF;
 RETURN NEW;
END;
$$;
CREATE TRIGGER es_proto_omit_trg BEFORE INSERT ON %[1]s.es_reactor_deliveries
FOR EACH ROW EXECUTE FUNCTION %[1]s.es_proto_omit_fn();`, f.schema, reactor, id)
	if _, err := tx.Exec(c, sql); err != nil {
		t.Fatal(err)
	}
	// Register cleanup before COMMIT so an ambiguous outcome is covered.
	cleanup := func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		tx, err := f.pool.Begin(c)
		if err != nil {
			t.Error("injection cleanup begin failed")
			return
		}
		defer rollbackOwnedTx(c, tx)
		if _, err := tx.Exec(c, fmt.Sprintf("DROP TRIGGER IF EXISTS es_proto_omit_trg ON %[1]s.es_reactor_deliveries; DROP FUNCTION IF EXISTS %[1]s.es_proto_omit_fn() RESTRICT", f.schema)); err != nil {
			t.Error("injection cleanup failed")
			return
		}
		if err := tx.Commit(c); err != nil {
			t.Error("injection cleanup commit failed")
		}
	}
	t.Cleanup(cleanup)
	if err := tx.Commit(c); err != nil {
		t.Fatal(err)
	}
	return cleanup
}

// Read the complete relevant durable state in one statement, through a
// connection acquired after each seed transaction has returned.
func protoCandidateState(t *testing.T, c context.Context, f *protoFixture) string {
	t.Helper()
	var state string
	err := f.pool.QueryRow(c, `SELECT jsonb_build_object(
 'queue',(SELECT jsonb_agg(to_jsonb(q) ORDER BY event_id) FROM es_proto_discovery_queue q),
 'barriers',(SELECT jsonb_agg(to_jsonb(b) ORDER BY org_id) FROM es_proto_tenant_barriers b),
 'subscriptions',(SELECT jsonb_agg(to_jsonb(s) ORDER BY org_id,subscription_ordinal) FROM es_proto_subscriptions s),
 'deliveries',(SELECT jsonb_agg(to_jsonb(d) ORDER BY reactor,event_id) FROM es_reactor_deliveries d)
 )::text`).Scan(&state)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func TestProto_17_MissingLiveCandidateAndUnequalBudgets(t *testing.T) {
	c, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f := newProtoFixture(t)
	const org = "org_A"
	for _, name := range []string{"omit-live-1", "omit-live-2", "omit-live-3"} {
		if _, err := protoRegisterSubscription(c, f.pool, org, name, []string{"MembershipInvited"}); err != nil {
			t.Fatal(err)
		}
	}
	ev := protoAppend(t, f.pool, fixtureKey("omit-live"), 0, "omit-live", invite("reader"))[0]
	budget := protoFanOutBudget{MaxSubscriptions: 3, MaxDeliveries: 1, TxTimeout: 5 * time.Second}
	first, err := protoDiscoverOneStep(c, f.pool, org, budget)
	want := protoFanOutReport{EventID: ev.EventID, ScannedSubs: 2, ConsumedPrefixSubs: 1, CandidateAttempts: 1, InsertedDeliveries: 1, RemainingCohortSpan: 2}
	if err != nil || first != want {
		t.Fatalf("first prefix: %+v %v", first, err)
	}
	if protoCount(t, f.pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor='omit-live-1' AND event_id=$1", ev.EventID) != 1 {
		t.Fatal("first candidate identity missing")
	}
	// Both remaining candidates attempted, one actually inserted before
	// verification fails; rollback must preserve the active sticky head.
	cleanup := protoOmitCandidate(t, f, "omit-live-3", ev.EventID)
	before := protoCandidateState(t, c, f)
	failedBudget := budget
	failedBudget.MaxDeliveries = 2
	failed, err := protoDiscoverOneStep(c, f.pool, org, failedBudget)
	if !errors.Is(err, ErrDiscoveryIntegrity) || failed != (protoFanOutReport{}) || protoCandidateState(t, c, f) != before {
		t.Fatalf("missing live candidate did not roll back: %+v %v", failed, err)
	}
	cleanup()
	second, err := protoDiscoverOneStep(c, f.pool, org, budget)
	want.RemainingCohortSpan = 1
	if err != nil || second != want {
		t.Fatalf("second prefix: %+v %v", second, err)
	}
	last, err := protoDiscoverOneStep(c, f.pool, org, budget)
	if err != nil || last != (protoFanOutReport{EventID: ev.EventID, ScannedSubs: 1, ConsumedPrefixSubs: 1, CandidateAttempts: 1, InsertedDeliveries: 1, EventCompleted: true}) {
		t.Fatalf("final prefix: %+v %v", last, err)
	}
	if protoCount(t, f.pool, "SELECT count(*) FROM es_reactor_deliveries WHERE event_id=$1 AND reactor IN ('omit-live-1','omit-live-2','omit-live-3')", ev.EventID) != 3 ||
		protoCount(t, f.pool, "SELECT count(*) FROM es_reactor_deliveries") != 3 ||
		protoCount(t, f.pool, "SELECT count(*) FROM es_proto_discovery_queue") != 0 ||
		protoCount(t, f.pool, "SELECT count(*) FROM es_proto_tenant_barriers WHERE org_id=$1 AND head_event_id=0 AND fanout_cursor=0 AND fanout_end=0", org) != 1 {
		t.Fatal("live retry lost or duplicated candidate")
	}
	assertPrototypeCompletenessInvariant(t, f.pool, org)
	t.Log("ES_DISC_01_MISSING_LIVE_CANDIDATE PASS scan=3 candidate=1 rollback=true exact=3")
}

func TestProto_18_MissingBackfillCandidateAndUnequalBudgets(t *testing.T) {
	c, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f := newProtoFixture(t)
	const org, name = "org_A", "omit-history"
	if err := f.dropCaptureTrigger(c); err != nil {
		t.Fatal(err)
	}
	events := protoAppend(t, f.pool, fixtureKey("omit-history"), 0, "omit-history", invite("reader"), invite("teacher"), invite("reader"))
	if err := f.installCaptureTrigger(c); err != nil {
		t.Fatal(err)
	}
	if _, err := protoRegisterSubscription(c, f.pool, org, name, []string{"MembershipInvited"}); err != nil {
		t.Fatal(err)
	}
	budget := protoBackfillBudget{MaxScanRows: 3, MaxDeliveries: 1, TxTimeout: 5 * time.Second}
	first, err := protoBackfillStep(c, f.pool, org, name, budget)
	want := protoBackfillReport{ScannedRows: 2, ConsumedPrefixRows: 1, CandidateAttempts: 1, InsertedDeliveries: 1, RemainingSpan: events[2].EventID - events[0].EventID}
	if err != nil || first != want {
		t.Fatalf("first prefix: %+v %v", first, err)
	}
	if protoCount(t, f.pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2", name, events[0].EventID) != 1 {
		t.Fatal("first historical identity missing")
	}
	cleanup := protoOmitCandidate(t, f, name, events[2].EventID)
	before := protoCandidateState(t, c, f)
	failedBudget := budget
	failedBudget.MaxDeliveries = 2
	failed, err := protoBackfillStep(c, f.pool, org, name, failedBudget)
	if !errors.Is(err, ErrDiscoveryIntegrity) || failed != (protoBackfillReport{}) || protoCandidateState(t, c, f) != before {
		t.Fatalf("missing historical candidate did not roll back: %+v %v", failed, err)
	}
	cleanup()
	second, err := protoBackfillStep(c, f.pool, org, name, budget)
	want.RemainingSpan = events[2].EventID - events[1].EventID
	if err != nil || second != want {
		t.Fatalf("second prefix: %+v %v", second, err)
	}
	last, err := protoBackfillStep(c, f.pool, org, name, budget)
	if err != nil || last != (protoBackfillReport{ScannedRows: 1, ConsumedPrefixRows: 1, CandidateAttempts: 1, InsertedDeliveries: 1, Completed: true}) {
		t.Fatalf("final prefix: %+v %v", last, err)
	}
	for _, e := range events {
		if protoCount(t, f.pool, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2", name, e.EventID) != 1 {
			t.Fatal("historical candidate skipped or duplicated")
		}
	}
	if protoCount(t, f.pool, "SELECT count(*) FROM es_reactor_deliveries") != 3 ||
		protoCount(t, f.pool, "SELECT count(*) FROM es_proto_subscriptions WHERE org_id=$1 AND reactor=$2 AND backfill_cursor=0 AND backfill_end=0", org, name) != 1 ||
		protoCount(t, f.pool, "SELECT count(*) FROM es_proto_discovery_queue") != 0 {
		t.Fatal("historical retry left inconsistent state")
	}
	assertPrototypeCompletenessInvariant(t, f.pool, org)
	t.Log("ES_DISC_01_MISSING_BACKFILL_CANDIDATE PASS scan=3 candidate=1 rollback=true exact=3")
}
