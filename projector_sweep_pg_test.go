package eventsourcing

import (
	"encoding/json"
	"errors"
	"testing"
)

func requireProjectionStreamError(t *testing.T, err error, key AggregateKey, cause error) {
	t.Helper()
	var failure *ProjectionStreamError
	if !errors.As(err, &failure) || failure == nil {
		t.Fatalf("expected a projection stream error, got %v", err)
	}
	if failure.Key != key || !errors.Is(err, cause) {
		t.Fatalf("expected stream %v and cause %v, got stream %v and error %v", key, cause, failure.Key, err)
	}
	if err.Error() != cause.Error() {
		t.Fatalf("expected original error text %q, got %q", cause.Error(), err.Error())
	}
}

func TestESGO01c3_SweepPagesAcrossStreamsAndEventPages(t *testing.T) {
	pool := poolForTest(t)
	keys := []AggregateKey{
		fixtureKey("sweep-a"), fixtureKey("sweep-b"), fixtureKey("sweep-c"),
	}
	for i, key := range keys {
		commitFixture(t, pool, key, 0, "sweep-commit-"+key.AggregateID,
			invite([]string{"reader", "teacher", "admin"}[i]),
			Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage("{}")})
	}
	// The same aggregate type in another tenant must not be discovered.
	foreign := AggregateKey{OrganizationID: "org_B", AggregateType: "OrganizationMembership", AggregateID: "sweep-foreign"}
	commitFixture(t, pool, foreign, 0, "sweep-foreign-commit", invite("reader"))

	p := fixtureGenerationProjector(4)
	scope := ProjectionScope{Projector: p.Name, OrganizationID: "org_A", AggregateType: p.AggregateType}
	first, err := p.SweepPendingPage(ctx, pool, scope, "", 2, 1)
	if err != nil || first.ScannedStreams != 2 || first.AppliedEvents != 2 || first.EndOfPass || first.NextAfterAggregateID != "sweep-b" {
		t.Fatalf("first page unexpected: %+v err=%v", first, err)
	}
	second, err := p.SweepPendingPage(ctx, pool, scope, first.NextAfterAggregateID, 2, 1)
	if err != nil || second.ScannedStreams != 1 || second.AppliedEvents != 1 || !second.EndOfPass || second.NextAfterAggregateID != "sweep-c" {
		t.Fatalf("second page unexpected: %+v err=%v", second, err)
	}
	// Each stream has one event remaining after the first scan pass.
	for _, key := range keys {
		var version int64
		if err := pool.QueryRow(ctx, "SELECT last_version FROM es_checkpoints WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5",
			p.Name, p.Generation, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&version); err != nil || version != 1 {
			t.Fatalf("first sweep checkpoint for %s = %d, %v", key.AggregateID, version, err)
		}
	}
	third, err := p.SweepPendingPage(ctx, pool, scope, "", 2, 1)
	if err != nil || third.ScannedStreams != 2 || third.AppliedEvents != 2 || third.EndOfPass {
		t.Fatalf("third page unexpected: %+v err=%v", third, err)
	}
	fourth, err := p.SweepPendingPage(ctx, pool, scope, third.NextAfterAggregateID, 2, 1)
	if err != nil || fourth.ScannedStreams != 1 || fourth.AppliedEvents != 1 || !fourth.EndOfPass {
		t.Fatalf("fourth page unexpected: %+v err=%v", fourth, err)
	}
	idle, err := p.SweepPendingPage(ctx, pool, scope, "", 2, 1)
	if err != nil || !idle.EndOfPass || idle.ScannedStreams != 0 || idle.AppliedEvents != 0 {
		t.Fatalf("idle pass unexpectedly changed checkpoints: %+v err=%v", idle, err)
	}

	for _, key := range keys {
		var status, role string
		var version int64
		if err := pool.QueryRow(ctx, "SELECT status,role,last_version FROM es_test_gen_view WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND generation=$4",
			key.OrganizationID, key.AggregateType, key.AggregateID, p.Generation).Scan(&status, &role, &version); err != nil || status != "active" || version != 2 {
			t.Fatalf("bad rebuilt view %s status=%s role=%s version=%d err=%v", key.AggregateID, status, role, version, err)
		}
	}
	var foreignProjected int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_test_gen_view WHERE org_id=$1", foreign.OrganizationID).Scan(&foreignProjected); err != nil || foreignProjected != 0 {
		t.Fatalf("foreign tenant leaked into projection: count=%d err=%v", foreignProjected, err)
	}
	var events, outbox int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_stored_events").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if events != 7 || outbox != 7 {
		t.Fatalf("sweep wrote source events or outbox: events=%d outbox=%d", events, outbox)
	}

	// A new commit to an earlier key is discovered after resetting the scan
	// cursor, rather than being lost forever.
	commitFixture(t, pool, keys[0], 2, "sweep-late-event",
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage("{\"role\":\"admin\"}")})
	behind, err := p.SweepPendingPage(ctx, pool, scope, fourth.NextAfterAggregateID, 2, 1)
	if err != nil || behind.ScannedStreams != 0 || !behind.EndOfPass {
		t.Fatalf("late earlier-key commit should wait for next pass: %+v err=%v", behind, err)
	}
	nextPass, err := p.SweepPendingPage(ctx, pool, scope, "", 2, 1)
	if err != nil || nextPass.ScannedStreams != 1 || nextPass.AppliedEvents != 1 || !nextPass.EndOfPass {
		t.Fatalf("late commit lost after cursor reset: %+v err=%v", nextPass, err)
	}
}

func TestESGO01c3_PartialSweepFailureResumesFromCommittedCursor(t *testing.T) {
	pool := poolForTest(t)
	keyA, keyB := fixtureKey("fail-a"), fixtureKey("fail-b")
	commitFixture(t, pool, keyA, 0, "sweep-fail-commit-a", invite("reader"))
	commitFixture(t, pool, keyB, 0, "sweep-fail-commit-b", invite("teacher"))
	p := fixtureGenerationProjector(5)
	scope := ProjectionScope{Projector: p.Name, OrganizationID: keyA.OrganizationID, AggregateType: keyA.AggregateType}
	calls := 0
	cause := errors.New("injected second stream failure")
	p.BeforeCheckpoint = func() error {
		calls++
		if calls == 2 {
			return cause
		}
		return nil
	}
	progress, err := p.SweepPendingPage(ctx, pool, scope, "", 2, 1)
	if err == nil || progress.ScannedStreams != 1 || progress.AppliedEvents != 1 || progress.NextAfterAggregateID != keyA.AggregateID || progress.EndOfPass {
		t.Fatalf("failure must preserve committed resume cursor: %+v err=%v", progress, err)
	}
	requireProjectionStreamError(t, err, keyB, cause)
	var checkpointA int64
	if err := pool.QueryRow(ctx, "SELECT last_version FROM es_checkpoints WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5",
		p.Name, p.Generation, keyA.OrganizationID, keyA.AggregateType, keyA.AggregateID).Scan(&checkpointA); err != nil || checkpointA != 1 {
		t.Fatalf("first checkpoint lost: %d %v", checkpointA, err)
	}
	var checkpointB, viewB int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_checkpoints WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5",
		p.Name, p.Generation, keyB.OrganizationID, keyB.AggregateType, keyB.AggregateID).Scan(&checkpointB); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_test_gen_view WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND generation=$4",
		keyB.OrganizationID, keyB.AggregateType, keyB.AggregateID, p.Generation).Scan(&viewB); err != nil {
		t.Fatal(err)
	}
	if checkpointB != 0 || viewB != 0 {
		t.Fatalf("failed stream persisted writes: checkpoint=%d view=%d", checkpointB, viewB)
	}
	p.BeforeCheckpoint = nil
	resumed, err := p.SweepPendingPage(ctx, pool, scope, progress.NextAfterAggregateID, 2, 1)
	if err != nil || resumed.ScannedStreams != 1 || resumed.AppliedEvents != 1 || !resumed.EndOfPass || resumed.NextAfterAggregateID != keyB.AggregateID {
		t.Fatalf("resume failed: %+v err=%v", resumed, err)
	}
	idle, err := p.SweepPendingPage(ctx, pool, scope, "", 2, 1)
	if err != nil || !idle.EndOfPass || idle.ScannedStreams != 0 {
		t.Fatalf("restored projector should be caught up: %+v err=%v", idle, err)
	}
}

func TestESGO01c3_SweepRejectsInvalidLimitsAndScope(t *testing.T) {
	p := fixtureGenerationProjector(6)
	scope := ProjectionScope{Projector: p.Name, OrganizationID: "org_A", AggregateType: p.AggregateType}
	for _, limit := range []int{0, -1, MaxProjectionSweepStreams + 1} {
		if _, err := p.SweepPendingPage(ctx, nil, scope, "", limit, 1); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid stream limit %d accepted: %v", limit, err)
		}
	}
	for _, limit := range []int{0, -1, MaxProjectionPageEvents + 1} {
		if _, err := p.SweepPendingPage(ctx, nil, scope, "", 1, limit); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid event limit %d accepted: %v", limit, err)
		}
	}
	bad := scope
	bad.Projector = "other-projector"
	if _, err := p.SweepPendingPage(ctx, nil, bad, "", 1, 1); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("foreign projector scope accepted: %v", err)
	}
}

func TestESGO01c3_EndOfPassDoesNotMeanFullyCaughtUp(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("sweep-one-long-stream")
	commitFixture(t, pool, key, 0, "sweep-one-long-stream-commit",
		invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage("{}")},
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage("{\"role\":\"teacher\"}")})
	p := fixtureGenerationProjector(7)
	scope := ProjectionScope{Projector: p.Name, OrganizationID: key.OrganizationID, AggregateType: key.AggregateType}
	for want := 1; want <= 3; want++ {
		page, err := p.SweepPendingPage(ctx, pool, scope, "", 2, 1)
		if err != nil || !page.EndOfPass || page.ScannedStreams != 1 || page.AppliedEvents != 1 {
			t.Fatalf("pass %d: scanning ended but must still handle long stream: %+v err=%v", want, page, err)
		}
		var checkpoint int64
		if err := pool.QueryRow(ctx, "SELECT last_version FROM es_checkpoints "+
			"WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5",
			p.Name, p.Generation, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&checkpoint); err != nil {
			t.Fatal(err)
		}
		if checkpoint != int64(want) {
			t.Fatalf("pass %d produced checkpoint %d", want, checkpoint)
		}
	}
	empty, err := p.SweepPendingPage(ctx, pool, scope, "", 2, 1)
	if err != nil || !empty.EndOfPass || empty.ScannedStreams != 0 {
		t.Fatalf("completed next pass should be empty: %+v err=%v", empty, err)
	}
}
