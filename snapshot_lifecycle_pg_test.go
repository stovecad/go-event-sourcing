package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Exercise the actual normal producer, not a raw trusted Snapshot DTO.
// The domain root remains pending through the physical source transaction;
// only after successful COMMIT do we acknowledge and persist its state.
func TestESGO159_CommittedProducerLifecycleAndReplayParity(t *testing.T) {
	pool := pgSnapshotFixture(t)
	key := fixtureKey("snapshot-producer-lifecycle")
	root, codec := pgMemberRoot(t, key)
	store := Store{Registry: root.registry}
	if err := root.Record(invite("reader")); err != nil {
		t.Fatal(err)
	}
	source, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, source)
	stored, err := store.AppendWithinTx(ctx, source, key, ExpectedVersion(0),
		EventMetadata{CommitID: "snapshot-producer-first", CommandID: "snapshot-producer-first", ActorID: "admin_A"}, root.PendingEvents())
	if err != nil {
		t.Fatal(err)
	}
	// A real INSERT exists in the source tx, but the root is still pending.
	// The typed producer must refuse it even on that same transaction.
	if err := SaveAggregateSnapshotWithinTx(ctx, source, root, codec); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("pending snapshot accepted: %v", err)
	}
	if root.Version() != 0 || len(root.PendingEvents()) != 1 {
		t.Fatal("snapshot producer acknowledged uncommitted events")
	}
	if got := mixedLoadCount(t, pool, "SELECT count(*) FROM es_snapshots"); got != 0 {
		t.Fatalf("snapshot visible before source commit: %d", got)
	}
	if err := source.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := root.AcceptCommitted(stored); err != nil {
		t.Fatal(err)
	}
	if root.Version() != 1 || len(root.PendingEvents()) != 0 {
		t.Fatal("committed root was not acknowledged")
	}

	// A snapshot write is independently rollbackable; it cannot roll back
	// the already committed source, and is invisible until its own COMMIT.
	snapTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, snapTx)
	if err := SaveAggregateSnapshotWithinTx(ctx, snapTx, root, codec); err != nil {
		t.Fatal(err)
	}
	if got := mixedLoadCount(t, pool, "SELECT count(*) FROM es_snapshots"); got != 0 {
		t.Fatalf("uncommitted snapshot visible: %d", got)
	}
	if err := snapTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if got := mixedLoadCount(t, pool, "SELECT count(*) FROM es_snapshots"); got != 0 {
		t.Fatalf("snapshot rollback persisted: %d", got)
	}
	assertSnapshot159Source(t, pool, 1)
	saveSnapshot159Root(t, pool, root, codec)
	assertSnapshot159Source(t, pool, 1)

	// Roll back a later authoritative command, discard its pending state.
	// It must not become a version-2 cache or leak into the version-1 cache.
	if err := root.Record(Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"rolled-back"}`)}); err != nil {
		t.Fatal(err)
	}
	source, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(ctx, source)
	if _, err := store.AppendWithinTx(ctx, source, key, ExpectedVersion(1),
		EventMetadata{CommitID: "snapshot-producer-aborted", CommandID: "snapshot-producer-aborted", ActorID: "admin_A"}, root.PendingEvents()); err != nil {
		t.Fatal(err)
	}
	if err := SaveAggregateSnapshotWithinTx(ctx, source, root, codec); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("pending second snapshot accepted: %v", err)
	}
	if err := source.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := root.DiscardPending(); err != nil {
		t.Fatal(err)
	}
	got, err := root.State()
	if err != nil || root.Version() != 1 || got.Role != "reader" || got.Steps != 1 {
		t.Fatalf("aborted state leaked: version=%d state=%+v err=%v", root.Version(), got, err)
	}
	assertSnapshot159Source(t, pool, 1)
	if got := mixedLoadCount(t, pool, "SELECT count(*) FROM es_snapshots"); got != 1 {
		t.Fatalf("aborted command changed snapshots: %d", got)
	}

	commitFixture(t, pool, key, 1, "snapshot-producer-activate",
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)},
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"teacher"}`)})
	foreign := key
	foreign.OrganizationID = "org_B"
	commitFixture(t, pool, foreign, 0, "snapshot-producer-foreign", invite("foreign"))
	foreignRoot, foreignCodec := pgMemberRoot(t, foreign)
	if err := foreignRoot.Rehydrate(committedHistory(t, pool, foreign, 0)); err != nil {
		t.Fatal(err)
	}
	saveSnapshot159Root(t, pool, foreignRoot, foreignCodec)

	// A trusted older committed prefix + canonical suffix matches full replay.
	oracle, _ := pgMemberRoot(t, key)
	if err := oracle.Rehydrate(committedHistory(t, pool, key, 0)); err != nil {
		t.Fatal(err)
	}
	want, err := oracle.State()
	if err != nil {
		t.Fatal(err)
	}
	state, version, report := restoreMemberFixture(t, pool, key, 1)
	if state != want || version != 3 || !report.UsedSnapshot || report.SnapshotVersion != 1 || report.ReplayedEvents != 2 {
		t.Fatalf("typed producer restore mismatch: state=%+v report=%+v version=%d", state, report, version)
	}
	if foreignState, foreignVersion, foreignReport := restoreMemberFixture(t, pool, foreign, 1); foreignState.Role != "foreign" || foreignVersion != 1 || !foreignReport.UsedSnapshot || foreignReport.ReplayedEvents != 0 {
		t.Fatal("same aggregate ID across tenants did not remain isolated")
	}
	saveSnapshot159Root(t, pool, oracle, codec)
	state, version, report = restoreMemberFixture(t, pool, key, 1)
	if state != want || version != 3 || !report.UsedSnapshot || report.SnapshotVersion != 3 || report.ReplayedEvents != 0 {
		t.Fatalf("head snapshot mismatch: %+v %+v", state, report)
	}
	assertSnapshot159Source(t, pool, 4)
	if got := mixedLoadCount(t, pool, "SELECT count(*) FROM es_snapshots"); got != 3 {
		t.Fatalf("unexpected snapshot cardinality: %d", got)
	}
	t.Log("SNAPSHOT159_LIFECYCLE pending_refused=true physical_commit=true snapshot_rollback=true aborted_source_discard=true tenant=true suffix_parity=true head_parity=true no_source_effects=true")
}

func saveSnapshot159Root(t *testing.T, pool *pgxpool.Pool, root *AggregateRoot[pgSnapshotMember], codec SnapshotCodec[pgSnapshotMember]) {
	t.Helper()
	c, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := pool.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(c, tx)
	if err := SaveAggregateSnapshotWithinTx(c, tx, root, codec); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(c); err != nil {
		t.Fatal(err)
	}
}

func assertSnapshot159Source(t *testing.T, pool *pgxpool.Pool, want int) {
	t.Helper()
	for _, table := range []string{"es_stored_events", "es_outbox"} {
		if n := mixedLoadCount(t, pool, "SELECT count(*) FROM "+table); n != want {
			t.Fatalf("snapshot changed %s: %d want %d", table, n, want)
		}
	}
}
