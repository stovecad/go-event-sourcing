package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestESGO01c1_ProjectorPagesResumeWithoutReEmittingOutbox(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("paged-member")
	commitFixture(t, pool, key, 0, "paged-commit",
		invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage("{}")},
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage("{\"role\":\"teacher\"}")},
		Event{Type: "MembershipRevoked", SchemaVersion: 1, Payload: json.RawMessage("{}")},
	)

	projector := fixtureProjector("OrganizationMembership", false)
	n, err := projector.ProjectStreamPage(ctx, pool, key, 2)
	if err != nil || n != 2 {
		t.Fatalf("first page: n=%d err=%v", n, err)
	}
	_, events, outbox, checkpoint := state(t, pool, key)
	if checkpoint != 2 || events != 4 || outbox != 4 {
		t.Fatalf("first page advanced incorrectly: checkpoint=%d events=%d outbox=%d", checkpoint, events, outbox)
	}

	n, err = projector.ProjectStreamPage(ctx, pool, key, 2)
	if err != nil || n != 2 {
		t.Fatalf("second page: n=%d err=%v", n, err)
	}
	n, err = projector.ProjectStreamPage(ctx, pool, key, 2)
	if err != nil || n != 0 {
		t.Fatalf("completed replay must be idempotent: n=%d err=%v", n, err)
	}
	var status, role string
	if err := pool.QueryRow(ctx, "SELECT status,role FROM es_test_member_view WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3", key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&status, &role); err != nil {
		t.Fatal(err)
	}
	_, events, outbox, checkpoint = state(t, pool, key)
	if checkpoint != 4 || status != "revoked" || role != "teacher" || events != 4 || outbox != 4 {
		t.Fatalf("bad terminal projection: checkpoint=%d status=%s role=%s events=%d outbox=%d", checkpoint, status, role, events, outbox)
	}

	// A separate generation can consume the same immutable source events
	// without advancing the production checkpoint or writing to outbox.
	shadow := Projector{
		Name: "membership-shadow", Generation: 2, AggregateType: key.AggregateType,
		Store: fixtureStore(),
		Apply: func(_ context.Context, _ pgx.Tx, _ AggregateKey, items []EventEnvelope) error {
			if len(items) != 2 {
				return errors.New("shadow page must be bounded")
			}
			return nil // read-only shadow fixture; production has its own tables
		},
	}
	n, err = shadow.ProjectStreamPage(ctx, pool, key, 2)
	if err != nil || n != 2 {
		t.Fatalf("shadow page: n=%d err=%v", n, err)
	}
	var shadowCheckpoint, liveCheckpoint int64
	if err := pool.QueryRow(ctx, "SELECT last_version FROM es_checkpoints WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5",
		shadow.Name, shadow.Generation, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&shadowCheckpoint); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT last_version FROM es_checkpoints WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5",
		projector.Name, projector.Generation, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&liveCheckpoint); err != nil {
		t.Fatal(err)
	}
	if shadowCheckpoint != 2 || liveCheckpoint != 4 {
		t.Fatalf("generation checkpoints mixed: shadow=%d live=%d", shadowCheckpoint, liveCheckpoint)
	}
	_, events, outbox, _ = state(t, pool, key)
	if events != 4 || outbox != 4 {
		t.Fatalf("pure replay wrote events or outbox: events=%d outbox=%d", events, outbox)
	}
}

func TestESGO01c1_ProjectorPageFailureRollsBackViewAndCheckpoint(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("paged-rollback")
	commitFixture(t, pool, key, 0, "paged-rollback-commit", invite("reader"))
	failing := fixtureProjector("OrganizationMembership", true)
	if _, err := failing.ProjectStreamPage(ctx, pool, key, 1); err == nil {
		t.Fatal("failure injection was not exercised")
	}
	var viewRows, checkpointRows int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_test_member_view").Scan(&viewRows); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_checkpoints").Scan(&checkpointRows); err != nil {
		t.Fatal(err)
	}
	if viewRows != 0 || checkpointRows != 0 {
		t.Fatalf("partial projection survived rollback: view=%d checkpoint=%d", viewRows, checkpointRows)
	}
	live := fixtureProjector("OrganizationMembership", false)
	if n, err := live.ProjectStreamPage(ctx, pool, key, 1); err != nil || n != 1 {
		t.Fatalf("restart failed: n=%d err=%v", n, err)
	}
	_, _, _, checkpoint := state(t, pool, key)
	if checkpoint != 1 {
		t.Fatalf("restart checkpoint=%d", checkpoint)
	}
}

func TestESGO01c1_RejectUnboundedPageAndInvalidProjector(t *testing.T) {
	key := fixtureKey("bad-page")
	for _, pageSize := range []int{-1, 0, MaxProjectionPageEvents + 1} {
		if _, err := (fixtureStore()).LoadStreamPageWithinTx(ctx, nil, key, 0, pageSize); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid LoadStreamPage limit %d: %v", pageSize, err)
		}
		if _, err := fixtureProjector("OrganizationMembership", false).ProjectStreamPage(ctx, nil, key, pageSize); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid ProjectStreamPage limit %d: %v", pageSize, err)
		}
	}
}

func TestESGO01c1_MissingTerminalStoredEventFailsClosed(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("paged-missing-tail")
	commitFixture(t, pool, key, 0, "paged-missing-tail-commit",
		invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage("{}")})

	// Simulate a corrupt disposable test DB: the authoritative stream head
	// still claims two events, but the terminal stored row is absent.
	if _, err := pool.Exec(ctx, "DELETE FROM es_outbox WHERE event_id IN ("+
		"SELECT event_id FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=2)",
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=2",
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}

	projector := fixtureProjector("OrganizationMembership", false)
	if n, err := projector.ProjectStreamPage(ctx, pool, key, 2); n != 0 || !errors.Is(err, ErrEventGap) {
		t.Fatalf("missing last event accepted: n=%d err=%v", n, err)
	}
	// An empty page after version 1 is also an integrity failure, not idle.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = projector.Store.LoadStreamPageWithinTx(ctx, tx, key, 1, 2)
	if !errors.Is(err, ErrEventGap) {
		t.Fatalf("empty page behind head accepted: %v", err)
	}
	_ = tx.Rollback(ctx)

	var checkpointRows, viewRows int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_checkpoints").Scan(&checkpointRows); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_test_member_view").Scan(&viewRows); err != nil {
		t.Fatal(err)
	}
	if checkpointRows != 0 || viewRows != 0 {
		t.Fatalf("corrupt history mutated checkpoint/view: checkpoint=%d view=%d", checkpointRows, viewRows)
	}
}

func TestESGO01c1_EmptyHeadAndMissingStreamAreDistinct(t *testing.T) {
	pool := poolForTest(t)
	store := fixtureStore()
	empty := fixtureKey("paged-head-zero")
	if _, err := pool.Exec(ctx, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) VALUES($1,$2,$3,0)",
		empty.OrganizationID, empty.AggregateType, empty.AggregateID); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	page, err := store.LoadStreamPageWithinTx(ctx, tx, empty, 0, 2)
	if err != nil || len(page) != 0 {
		t.Fatalf("real empty stream rejected: len=%d err=%v", len(page), err)
	}
	missing := fixtureKey("paged-no-head")
	if _, err := store.LoadStreamPageWithinTx(ctx, tx, missing, 0, 2); !errors.Is(err, ErrEventGap) {
		t.Fatalf("missing stream head accepted as empty: %v", err)
	}
	_ = tx.Rollback(ctx)
}
