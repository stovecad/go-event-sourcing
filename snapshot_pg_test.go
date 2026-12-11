package eventsourcing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func pgSnapshotFixture(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return poolForTest(t)
}

type pgSnapshotMember struct {
	Role   string `json:"role"`
	Active bool   `json:"active"`
	Steps  int    `json:"steps"`
}

func pgMemberRoot(t *testing.T, key AggregateKey) (*AggregateRoot[pgSnapshotMember], SnapshotCodec[pgSnapshotMember]) {
	t.Helper()
	root, err := NewAggregateRoot(key, pgSnapshotMember{}, func(s pgSnapshotMember) (pgSnapshotMember, error) { return s, nil }, fixtureRegistry())
	if err != nil {
		t.Fatal(err)
	}
	applyRole := func(s *pgSnapshotMember, payload json.RawMessage) error {
		var input struct {
			Role string `json:"role"`
		}
		if err := json.Unmarshal(payload, &input); err != nil {
			return err
		}
		s.Role = input.Role
		s.Steps++
		return nil
	}
	if err := root.AddPartial(AggregatePartial[pgSnapshotMember]{Name: "state", Handlers: map[EventSignature]AggregateReducer[pgSnapshotMember]{
		{Type: "MembershipInvited", SchemaVersion: 1}:     applyRole,
		{Type: "MembershipRoleChanged", SchemaVersion: 1}: applyRole,
		{Type: "MembershipActivated", SchemaVersion: 1}:   func(s *pgSnapshotMember, _ json.RawMessage) error { s.Active = true; s.Steps++; return nil },
	}}); err != nil {
		t.Fatal(err)
	}
	codec := SnapshotCodec[pgSnapshotMember]{SchemaVersion: 1, Encode: func(s pgSnapshotMember) (json.RawMessage, error) { return json.Marshal(s) }, Decode: func(data json.RawMessage) (pgSnapshotMember, error) {
		var s pgSnapshotMember
		if err := json.Unmarshal(data, &s); err != nil {
			return s, err
		}
		if s.Steps < 1 || s.Role == "" {
			return s, ErrInvalidSnapshot
		}
		return s, nil
	}}
	return root, codec
}

func committedHistory(t *testing.T, pool *pgxpool.Pool, key AggregateKey, afterVersion int64) []EventEnvelope {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	history, err := fixtureStore().LoadStreamWithinTx(ctx, tx, key, afterVersion)
	if err != nil {
		t.Fatal(err)
	}
	return history
}

func saveSnapshotFixture(t *testing.T, pool *pgxpool.Pool, snap Snapshot) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := (SnapshotStore{}).SaveWithinTx(ctx, tx, snap); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func restoreMemberFixture(t *testing.T, pool *pgxpool.Pool, key AggregateKey, schemaVersion int) (pgSnapshotMember, int64, SnapshotRestoreReport) {
	t.Helper()
	root, codec := pgMemberRoot(t, key)
	codec.SchemaVersion = schemaVersion
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	report, err := RestoreAggregateWithinTx(ctx, tx, Store{Registry: root.registry}, root, codec, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	state, err := root.State()
	if err != nil {
		t.Fatal(err)
	}
	return state, root.Version(), report
}

func TestESGO01b3_RealPostgresSnapshotRestoreCorruptionAndFullReplay(t *testing.T) {
	pool := pgSnapshotFixture(t)
	key := fixtureKey("snapshot-replay")
	commitFixture(t, pool, key, 0, "snap-one", invite("reader"))
	one, codec := pgMemberRoot(t, key)
	if err := one.Rehydrate(committedHistory(t, pool, key, 0)); err != nil {
		t.Fatal(err)
	}
	snap1, err := SnapshotFromAggregate(one, codec)
	if err != nil {
		t.Fatal(err)
	}
	saveSnapshotFixture(t, pool, snap1)
	commitFixture(t, pool, key, 1, "snap-two", Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})
	commitFixture(t, pool, key, 2, "snap-three", Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"writer"}`)})
	three, codec := pgMemberRoot(t, key)
	if err := three.Rehydrate(committedHistory(t, pool, key, 0)); err != nil {
		t.Fatal(err)
	}
	snap3, err := SnapshotFromAggregate(three, codec)
	if err != nil {
		t.Fatal(err)
	}
	saveSnapshotFixture(t, pool, snap3)
	var originalEvents, originalOutbox int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM es_stored_events`).Scan(&originalEvents); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM es_outbox`).Scan(&originalOutbox); err != nil {
		t.Fatal(err)
	}

	state, version, report := restoreMemberFixture(t, pool, key, 1)
	if !report.UsedSnapshot || report.SnapshotVersion != 3 || report.ReplayedEvents != 0 || report.RejectedSnapshots != 0 || version != 3 || state.Role != "writer" || !state.Active || state.Steps != 3 {
		t.Fatalf("incorrect newest snapshot: state=%+v report=%+v version=%d", state, report, version)
	}

	// Adversarial fixture bypasses public SaveWithinTx only to simulate bitrot.
	if _, err := pool.Exec(ctx, `UPDATE es_snapshots SET state_payload=$4 WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=3`, key.OrganizationID, key.AggregateType, key.AggregateID, []byte(`{"role":"tampered"}`)); err != nil {
		t.Fatal(err)
	}
	state, version, report = restoreMemberFixture(t, pool, key, 1)
	if !report.UsedSnapshot || report.SnapshotVersion != 1 || report.RejectedSnapshots != 1 || report.ReplayedEvents != 2 || version != 3 || state.Role != "writer" || !state.Active || state.Steps != 3 {
		t.Fatalf("older snapshot fallback wrong: state=%+v report=%+v version=%d", state, report, version)
	}

	// Corrupt both snapshots: full event replay is the sole recovery authority.
	if _, err := pool.Exec(ctx, `UPDATE es_snapshots SET checksum=decode(repeat('00',32),'hex') WHERE stream_version=1`); err != nil {
		t.Fatal(err)
	}
	state, version, report = restoreMemberFixture(t, pool, key, 1)
	if report.UsedSnapshot || report.RejectedSnapshots != 2 || report.ReplayedEvents != 3 || version != 3 || state.Role != "writer" || state.Steps != 3 {
		t.Fatalf("full replay fallback wrong: state=%+v report=%+v version=%d", state, report, version)
	}
	// Incompatible state snapshot schema also falls back to source events.
	state, version, report = restoreMemberFixture(t, pool, key, 2)
	if report.UsedSnapshot || report.ReplayedEvents != 3 || version != 3 || state.Role != "writer" {
		t.Fatalf("schema incompatibility not handled: %+v %+v", report, state)
	}
	var eventsAfter, outboxAfter int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM es_stored_events`).Scan(&eventsAfter); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM es_outbox`).Scan(&outboxAfter); err != nil {
		t.Fatal(err)
	}
	if eventsAfter != originalEvents || outboxAfter != originalOutbox {
		t.Fatalf("replay rewrote source-of-truth events/outbox: %d/%d → %d/%d", originalEvents, originalOutbox, eventsAfter, outboxAfter)
	}
}

func TestESGO01b3_RealPostgresSnapshotRollbackDuplicateFutureAndTenant(t *testing.T) {
	pool := pgSnapshotFixture(t)
	key := fixtureKey("snapshot-atomic")
	commitFixture(t, pool, key, 0, "snapshot-atomic-invite", invite("reader"))
	root, codec := pgMemberRoot(t, key)
	if err := root.Rehydrate(committedHistory(t, pool, key, 0)); err != nil {
		t.Fatal(err)
	}
	snapshot, err := SnapshotFromAggregate(root, codec)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = (SnapshotStore{}).SaveWithinTx(ctx, tx, snapshot); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = pool.QueryRow(ctx, `SELECT count(*) FROM es_snapshots`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("rollback persisted snapshot: count=%d err=%v", count, err)
	}
	saveSnapshotFixture(t, pool, snapshot)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = (SnapshotStore{}).SaveWithinTx(ctx, tx, snapshot); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatalf("duplicate did not fail: %v", err)
	}
	_ = tx.Rollback(ctx)
	future := snapshot
	future.StreamVersion = 9
	future.Checksum = checksumSnapshot(future)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = (SnapshotStore{}).SaveWithinTx(ctx, tx, future); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("future snapshot accepted: %v", err)
	}
	_ = tx.Rollback(ctx)
	alien := snapshot
	alien.Key.OrganizationID = "other"
	alien.Checksum = checksumSnapshot(alien)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = (SnapshotStore{}).SaveWithinTx(ctx, tx, alien); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("tenant-free snapshot accepted: %v", err)
	}
	_ = tx.Rollback(ctx)
	var raw []byte
	if err := pool.QueryRow(ctx, `SELECT state_payload FROM es_snapshots WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=1`, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&raw); err != nil || !bytes.Equal(raw, snapshot.State) {
		t.Fatalf("duplicate or rejected writes replaced bytes: %v", err)
	}
}

func TestSnapshotCodecVersionsCanShareDifferentStreamVersions(t *testing.T) {
	pool := pgSnapshotFixture(t)
	key := fixtureKey("snapshot-schema-refresh")
	commitFixture(t, pool, key, 0, "snapshot-schema-refresh", invite("reader"))
	root, oldCodec := pgMemberRoot(t, key)
	if err := root.Rehydrate(committedHistory(t, pool, key, 0)); err != nil {
		t.Fatal(err)
	}
	old, err := SnapshotFromAggregate(root, oldCodec)
	if err != nil {
		t.Fatal(err)
	}
	saveSnapshotFixture(t, pool, old)
	newCodec := oldCodec
	newCodec.SchemaVersion++
	if _, version, report := restoreMemberFixture(t, pool, key, newCodec.SchemaVersion); version != 1 || report.UsedSnapshot || report.ReplayedEvents != 1 {
		t.Fatalf("new codec did not fall back to source: version=%d report=%+v", version, report)
	}
	commitFixture(t, pool, key, 1, "snapshot-schema-next-version", Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})
	if err := root.ApplyHistory(committedHistory(t, pool, key, 1)); err != nil {
		t.Fatal(err)
	}
	saveSnapshot159Root(t, pool, root, newCodec)
	want, err := root.State()
	if err != nil {
		t.Fatal(err)
	}
	for _, codec := range []SnapshotCodec[pgSnapshotMember]{oldCodec, newCodec} {
		got, version, report := restoreMemberFixture(t, pool, key, codec.SchemaVersion)
		if got != want || version != 2 || !report.UsedSnapshot || report.SnapshotVersion != int64(codec.SchemaVersion) || report.ReplayedEvents != 2-codec.SchemaVersion {
			t.Fatalf("codec %d did not restore its snapshot and suffix: state=%+v version=%d report=%+v", codec.SchemaVersion, got, version, report)
		}
	}
}

// A stream with more snapshots than the cap must never preload every state,
// and budget exhaustion must fall back to the full immutable event history.
func TestESGO01b3_BoundedSnapshotCandidateCountAndBytes(t *testing.T) {
	pool := pgSnapshotFixture(t)
	key := fixtureKey("snapshot-many-candidates")
	n := MaxSnapshotCandidateCount + 4
	events := make([]Event, n)
	for i := range events {
		events[i] = invite("reader")
	}
	commitFixture(t, pool, key, 0, "snapshot-bounded-commit", events...)
	for version := 1; version <= n; version++ {
		raw, err := json.Marshal(pgSnapshotMember{Role: "reader", Steps: version})
		if err != nil {
			t.Fatal(err)
		}
		snap, err := NewSnapshot(key, int64(version), 1, raw)
		if err != nil {
			t.Fatal(err)
		}
		saveSnapshotFixture(t, pool, snap)
	}
	// Test-only corruption of all checksums; no snapshot may be trusted.
	if _, err := pool.Exec(ctx, "UPDATE es_snapshots SET checksum=decode(repeat('00',32),'hex') WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3", key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	candidates, err := (SnapshotStore{}).loadCandidatesWithinTx(ctx, tx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != MaxSnapshotCandidateCount {
		t.Fatalf("candidate count not capped: %d", len(candidates))
	}
	root, codec := pgMemberRoot(t, key)
	report, err := RestoreAggregateWithinTx(ctx, tx, Store{Registry: root.registry}, root, codec, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	state, err := root.State()
	if err != nil || report.UsedSnapshot || report.ReplayedEvents != n || report.RejectedSnapshots != len(candidates) || root.Version() != int64(n) || state.Steps != n || state.Role != "reader" {
		t.Fatalf("invalid bounded fallback: %+v %+v %v", state, report, err)
	}

	// Four nearly-4MiB rows exceed the total 8MiB buffer; only two fit.
	bigKey := fixtureKey("snapshot-byte-budget")
	bigEvents := []Event{invite("reader"), invite("reader"), invite("reader"), invite("reader")}
	commitFixture(t, pool, bigKey, 0, "snapshot-big-commit", bigEvents...)
	padded := json.RawMessage("{\"pad\":\"" + strings.Repeat("x", MaxSnapshotBytes-100) + "\"}")
	for version := 1; version <= 4; version++ {
		snap, err := NewSnapshot(bigKey, int64(version), 1, padded)
		if err != nil {
			t.Fatal(err)
		}
		saveSnapshotFixture(t, pool, snap)
	}
	btx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	bounded, err := (SnapshotStore{}).loadCandidatesWithinTx(ctx, btx, bigKey)
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, candidate := range bounded {
		total += len(candidate.State)
	}
	if total > MaxSnapshotCandidateTotalBytes || len(bounded) != 2 {
		t.Fatalf("snapshot byte budget violated: rows=%d bytes=%d", len(bounded), total)
	}
	bigRoot, bigCodec := pgMemberRoot(t, bigKey)
	bigReport, err := RestoreAggregateWithinTx(ctx, btx, Store{Registry: bigRoot.registry}, bigRoot, bigCodec, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := btx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	bigState, err := bigRoot.State()
	if err != nil || bigReport.UsedSnapshot || bigReport.ReplayedEvents != 4 || bigState.Steps != 4 || bigState.Role != "reader" {
		t.Fatalf("resource cap skipped source events: %+v %+v %v", bigState, bigReport, err)
	}
}

func TestESGO01b3_PagedRestoreParityCancellationAndBudget(t *testing.T) {
	pool := pgSnapshotFixture(t)
	key := fixtureKey("snapshot-paged")
	const n = MaxProjectionPageEvents*2 + 17
	events := make([]Event, n)
	for i := range events {
		events[i] = invite("reader")
	}
	commitFixture(t, pool, key, 0, "snapshot-paged-commit", events...)
	history := committedHistory(t, pool, key, 0)
	prefix, codec := pgMemberRoot(t, key)
	if err := prefix.Rehydrate(history[:17]); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := SaveAggregateSnapshotWithinTx(ctx, tx, prefix, codec); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	oracle, _ := pgMemberRoot(t, key)
	if err := oracle.Rehydrate(history); err != nil {
		t.Fatal(err)
	}
	want, _ := oracle.State()
	root, codec := pgMemberRoot(t, key)
	store := Store{Registry: root.registry}
	budget := AggregateReplayBudget{MaxEvents: 31, MaxEventBytes: 1024, MaxPageBytes: 32768, PageTimeout: time.Second}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	report, err := RestoreAggregateBudgetedWithinTx(ctx, tx, store, root, codec, budget, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := root.State()
	if got != want || root.Version() != n || !report.UsedSnapshot || report.ReplayedEvents != n-17 {
		t.Fatalf("paged snapshot parity failed: version=%d report=%+v", root.Version(), report)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE es_snapshots SET checksum=decode(repeat('00',32),'hex') WHERE aggregate_id=$1", key.AggregateID); err != nil {
		t.Fatal(err)
	}
	// Starting with an already reconstructed prefix tests that failure does
	// not publish even a partially rebuilt or reset aggregate.
	recovered, codec := pgMemberRoot(t, key)
	if err := recovered.Rehydrate(history[:3]); err != nil {
		t.Fatal(err)
	}
	before, _ := recovered.State()
	store = Store{Registry: recovered.registry}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	small := budget
	small.MaxEventBytes = 1
	if _, err := RestoreAggregateBudgetedWithinTx(ctx, tx, store, recovered, codec, small, nil); !errors.Is(err, ErrReplayBudgetExceeded) {
		t.Fatalf("budget failure not propagated: %v", err)
	}
	after, _ := recovered.State()
	if after != before || recovered.Version() != 3 {
		t.Fatal("budget failure published partial root")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := RestoreAggregateBudgetedWithinTx(canceled, tx, store, recovered, codec, budget, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation not propagated: %v", err)
	}
	after, _ = recovered.State()
	if after != before || recovered.Version() != 3 {
		t.Fatal("cancellation published partial root")
	}
	report, err = RestoreAggregateBudgetedWithinTx(ctx, tx, store, recovered, codec, budget, nil)
	if err != nil {
		t.Fatal(err)
	}
	after, _ = recovered.State()
	if after != want || recovered.Version() != n || report.UsedSnapshot || report.ReplayedEvents != n || report.RejectedSnapshots != 1 {
		t.Fatalf("paged full fallback parity failed: version=%d report=%+v", recovered.Version(), report)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestDefaultSnapshotRestoreShrinksPageToByteBudget(t *testing.T) {
	pool := pgSnapshotFixture(t)
	key := fixtureKey("snapshot-shrink-page")
	signature := EventSignature{Type: "Counted", SchemaVersion: 1}
	// The contents are immaterial. Avoid decoding multi-megabyte fields in
	// the test validator and reducer on top of the library's JSON validation.
	store := Store{Registry: NewRegistry()}
	if err := store.Registry.Register(signature.Type, signature.SchemaVersion, func(json.RawMessage) error { return nil }); err != nil {
		t.Fatal(err)
	}
	root, err := NewAggregateRoot(key, 0, func(s int) (int, error) { return s, nil }, store.Registry)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(AggregatePartial[int]{Name: "counter", Handlers: map[EventSignature]AggregateReducer[int]{
		signature: func(s *int, _ json.RawMessage) error {
			*s = *s + 1
			return nil
		},
	}}); err != nil {
		t.Fatal(err)
	}
	codec := SnapshotCodec[int]{SchemaVersion: 1, Encode: func(s int) (json.RawMessage, error) { return json.Marshal(s) }, Decode: func(data json.RawMessage) (int, error) {
		var s int
		err := json.Unmarshal(data, &s)
		return s, err
	}}
	payload := json.RawMessage("\"" + strings.Repeat("x", int(MaxAggregateReplayPageBytes/3)) + "\"")
	event := Event{Type: signature.Type, SchemaVersion: signature.SchemaVersion, Payload: payload}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	meta := EventMetadata{CommitID: "snapshot-shrink-page", CommandID: "snapshot-shrink-page", ActorID: "actor"}
	if _, err := store.AppendWithinTx(ctx, tx, key, 0, meta, []Event{event, event, event}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)

	budget := AggregateReplayBudget{
		MaxEvents: MaxProjectionPageEvents, MaxEventBytes: MaxAggregateReplayEventBytes,
		MaxPageBytes: MaxAggregateReplayPageBytes, PageTimeout: 10 * time.Second,
	}
	if report, err := RestoreAggregateBudgetedWithinTx(ctx, tx, store, root, codec, budget, nil); !errors.Is(err, ErrReplayBudgetExceeded) || root.Version() != 0 || report != (SnapshotRestoreReport{}) {
		t.Fatalf("explicit byte budget did not fail atomically: version=%d report=%+v err=%v", root.Version(), report, err)
	}
	callerCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	deadline, _ := callerCtx.Deadline()
	tracked := &snapshotPageDeadlineTx{Tx: tx, deadline: deadline}
	report, err := RestoreAggregateWithinTx(callerCtx, tracked, store, root, codec, nil)
	if err != nil || root.Version() != 3 || report.UsedSnapshot || report.ReplayedEvents != 3 {
		t.Fatalf("default restore did not make progress: version=%d report=%+v err=%v", root.Version(), report, err)
	}
	if tracked.pages < 2 || tracked.escapedDeadline {
		t.Fatalf("default restore retries did not honor the caller deadline: pages=%d escaped=%v", tracked.pages, tracked.escapedDeadline)
	}
	state, err := root.State()
	if err != nil || state != 3 {
		t.Fatalf("restored state did not include every event: %+v err=%v", state, err)
	}
}

type snapshotPageDeadlineTx struct {
	pgx.Tx
	deadline        time.Time
	pages           int
	escapedDeadline bool
}

func (tx *snapshotPageDeadlineTx) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	if query == streamPageBudgetedQuery {
		tx.pages++
		deadline, ok := ctx.Deadline()
		tx.escapedDeadline = tx.escapedDeadline || !ok || deadline.After(tx.deadline)
	}
	return tx.Tx.Query(ctx, query, args...)
}

func TestESGO01b3_PersistedChecksumValidWrongStateIsNotProvenance(t *testing.T) {
	pool := pgSnapshotFixture(t)
	key := fixtureKey("snapshot-trusted-boundary")
	commitFixture(t, pool, key, 0, "snapshot-trusted-commit", invite("reader"))
	oracle, codec := pgMemberRoot(t, key)
	if err := oracle.Rehydrate(committedHistory(t, pool, key, 0)); err != nil {
		t.Fatal(err)
	}
	wrong, err := codec.Encode(pgSnapshotMember{Role: "writer", Steps: 1})
	if err != nil {
		t.Fatal(err)
	}
	forged, err := NewSnapshot(key, 1, codec.SchemaVersion, wrong)
	if err != nil || VerifySnapshot(forged) != nil {
		t.Fatal("negative control must have a valid checksum")
	}
	// Simulates a trusted Go writer violating its contract; no user path.
	saveSnapshotFixture(t, pool, forged)
	got, _, report := restoreMemberFixture(t, pool, key, 1)
	want, _ := oracle.State()
	if !report.UsedSnapshot || report.ReplayedEvents != 0 || got == want || want.Role != "reader" {
		t.Fatal("negative control did not demonstrate checksum limitation")
	}
}

func TestESGO01b3_ActualRestoreUpcastReducerFallbackAndSourceGap(t *testing.T) {
	pool := pgSnapshotFixture(t)
	key := fixtureKey("snapshot-upcast-fallback")
	commitFixture(t, pool, key, 0, "snapshot-upcast-commit",
		invite("first"), invite("second"), invite("third"), invite("fourth"))
	history := committedHistory(t, pool, key, 0)

	registry := fixtureRegistry()
	if err := registry.Register("MembershipInvited", 2, func(payload json.RawMessage) error {
		var value struct {
			RoleName string `json:"roleName"`
		}
		if err := json.Unmarshal(payload, &value); err != nil || value.RoleName == "" {
			return ErrInvalidEvent
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	upcasters := NewUpcasters(registry)
	if err := upcasters.SetCurrent("MembershipInvited", 2); err != nil {
		t.Fatal(err)
	}
	if err := upcasters.Register("MembershipInvited", 1, 2, func(payload json.RawMessage) (json.RawMessage, error) {
		var value struct {
			Role string `json:"role"`
		}
		if err := json.Unmarshal(payload, &value); err != nil {
			return nil, err
		}
		return json.Marshal(map[string]string{"roleName": value.Role})
	}); err != nil {
		t.Fatal(err)
	}
	newRoot := func(onApply func(string)) *AggregateRoot[pgSnapshotMember] {
		t.Helper()
		root, err := NewAggregateRoot(key, pgSnapshotMember{}, func(s pgSnapshotMember) (pgSnapshotMember, error) { return s, nil }, registry)
		if err != nil {
			t.Fatal(err)
		}
		if err := root.AddPartial(AggregatePartial[pgSnapshotMember]{Name: "current-member", Handlers: map[EventSignature]AggregateReducer[pgSnapshotMember]{
			{Type: "MembershipInvited", SchemaVersion: 2}: func(s *pgSnapshotMember, p json.RawMessage) error {
				var value struct {
					RoleName string `json:"roleName"`
				}
				if err := json.Unmarshal(p, &value); err != nil {
					return err
				}
				// Domain invariant deliberately rejects a stale but
				// codec-decodable cache when applying the third event.
				if value.RoleName == "third" && s.Steps != 2 {
					return ErrInvalidEvent
				}
				s.Role = value.RoleName
				s.Steps++
				if onApply != nil {
					onApply(value.RoleName)
				}
				return nil
			},
		}}); err != nil {
			t.Fatal(err)
		}
		return root
	}
	_, codec := pgMemberRoot(t, key)
	store := Store{Registry: registry}
	prefix := newRoot(nil)
	if err := prefix.RehydrateUpcast(history[:1], upcasters); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := SaveAggregateSnapshotWithinTx(ctx, tx, prefix, codec); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// Trusted-writer negative fixture: valid bytes/hash, but domain reducer
	// rejects this cache during suffix replay. Older prefix must be used.
	raw, err := codec.Encode(pgSnapshotMember{Role: "second", Steps: 99})
	if err != nil {
		t.Fatal(err)
	}
	bad, err := NewSnapshot(key, 2, codec.SchemaVersion, raw)
	if err != nil {
		t.Fatal(err)
	}
	saveSnapshotFixture(t, pool, bad)

	oracle := newRoot(nil)
	if err := oracle.RehydrateUpcast(history, upcasters); err != nil {
		t.Fatal(err)
	}
	want, _ := oracle.State()
	root := newRoot(nil)
	budget := replayBudget(1, 1024, 4096)
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	report, err := RestoreAggregateBudgetedWithinTx(ctx, tx, store, root, codec, budget, upcasters)
	got, _ := root.State()
	if err != nil || got != want || root.Version() != 4 || !report.UsedSnapshot ||
		report.SnapshotVersion != 1 || report.RejectedSnapshots != 1 || report.ReplayedEvents != 3 {
		t.Fatalf("upcast/reducer fallback parity failed: version=%d report=%+v err=%v", root.Version(), report, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Cancel after a successful private suffix page and while applying the
	// next page. No completed prefix or partial page may be published.
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	seenSecond, seenThird := false, false
	canceledRoot := newRoot(func(role string) {
		if role == "second" {
			seenSecond = true
		}
		if role == "third" {
			seenThird = true
			cancel()
		}
	})
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	report, err = RestoreAggregateBudgetedWithinTx(cancelCtx, tx, store, canceledRoot, codec, budget, upcasters)
	canceledState, _ := canceledRoot.State()
	if !errors.Is(err, context.Canceled) || !seenSecond || !seenThird ||
		canceledRoot.Version() != 0 || canceledState != (pgSnapshotMember{}) || report != (SnapshotRestoreReport{}) {
		t.Fatalf("mid-replay cancellation published state: version=%d report=%+v err=%v", canceledRoot.Version(), report, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Corrupt only disposable stored history: remove the final event while
	// preserving the head. A snapshot must not mask a missing suffix.
	if _, err := pool.Exec(ctx, "DELETE FROM es_outbox WHERE event_id IN (SELECT event_id FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=4)", key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=4", key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	report, err = RestoreAggregateBudgetedWithinTx(ctx, tx, store, prefix, codec, budget, upcasters)
	state, _ := prefix.State()
	if !errors.Is(err, ErrEventGap) || prefix.Version() != 1 || state.Role != "first" ||
		state.Steps != 1 || report != (SnapshotRestoreReport{}) {
		t.Fatalf("source gap was hidden by snapshot: version=%d report=%+v err=%v", prefix.Version(), report, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
}
