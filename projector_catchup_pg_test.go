package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func catchUpBudget(pages, streams, events int) ProjectionCatchUpBudget {
	return ProjectionCatchUpBudget{
		MaxPages: pages, StreamsPerPage: streams,
		EventsPerStreamPage: events,
	}
}

func TestESGO01q_LongStreamNeverConflatesPassEndWithCatchUp(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("catchup-long-stream")
	commitFixture(t, pool, key, 0, "catchup-long-commit",
		invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)},
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"admin"}`)})
	p := fixtureGenerationProjector(21)
	scope := ProjectionScope{
		Projector: p.Name, OrganizationID: key.OrganizationID,
		AggregateType: key.AggregateType,
	}
	for n := 1; n <= 2; n++ {
		result, err := p.CatchUpProjectionPages(ctx, pool, scope, "",
			catchUpBudget(1, 2, 1))
		if err != nil || result.CaughtUpAtObservation || !result.BudgetExhausted ||
			!result.EndedKeyspacePass || result.CompletedPasses != 1 ||
			result.ScannedStreams != 1 || result.AppliedEvents != 1 ||
			result.LastLag.LaggingStreams != 1 ||
			result.LastLag.LaggingEvents != int64(3-n) ||
			result.NextAfterAggregateID != "" {
			t.Fatalf("pass %d falsely reported catch-up: %+v err=%v", n, result, err)
		}
	}
	final, err := p.CatchUpProjectionPages(ctx, pool, scope, "",
		catchUpBudget(1, 2, 1))
	if err != nil || !final.CaughtUpAtObservation ||
		final.BudgetExhausted || final.AppliedEvents != 1 ||
		final.LastLag.LaggingStreams != 0 || final.LastLag.LaggingEvents != 0 ||
		final.NextAfterAggregateID != "" {
		t.Fatalf("long stream never reached observed catch-up: %+v err=%v", final, err)
	}
	idle, err := p.CatchUpProjectionPages(ctx, pool, scope, "",
		catchUpBudget(1, 2, 1))
	if err != nil || !idle.CaughtUpAtObservation ||
		idle.AppliedEvents != 0 || idle.ScannedStreams != 0 {
		t.Fatalf("idempotent idle sweep failed: %+v err=%v", idle, err)
	}
	var status, role string
	var version int64
	if err := pool.QueryRow(ctx, "SELECT status,role,last_version FROM es_test_gen_view "+
		"WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND generation=$4",
		key.OrganizationID, key.AggregateType, key.AggregateID, p.Generation).
		Scan(&status, &role, &version); err != nil ||
		status != "active" || role != "admin" || version != 3 {
		t.Fatalf("long stream projection differs: %s/%s/%d err=%v",
			status, role, version, err)
	}
	var source, outbox int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_stored_events").Scan(&source); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if source != 3 || outbox != 3 {
		t.Fatalf("catch-up emitted source or outbox: source=%d outbox=%d", source, outbox)
	}
}

func TestESGO01q_CursorResumeAndLateCommitBehindCursor(t *testing.T) {
	pool := poolForTest(t)
	keyA := fixtureKey("catchup-a")
	keyB := fixtureKey("catchup-b")
	commitFixture(t, pool, keyA, 0, "catchup-first-a", invite("reader"))
	commitFixture(t, pool, keyB, 0, "catchup-first-b", invite("teacher"))
	foreign := AggregateKey{
		OrganizationID: "org_B",
		AggregateType:  keyA.AggregateType,
		AggregateID:    "catchup-foreign",
	}
	commitFixture(t, pool, foreign, 0, "catchup-foreign", invite("member"))
	p := fixtureGenerationProjector(22)
	scope := ProjectionScope{
		Projector: p.Name, OrganizationID: keyA.OrganizationID,
		AggregateType: keyA.AggregateType,
	}
	budget := catchUpBudget(1, 1, 1)
	first, err := p.CatchUpProjectionPages(ctx, pool, scope, "", budget)
	if err != nil || first.EndedKeyspacePass ||
		first.NextAfterAggregateID != keyA.AggregateID ||
		first.CaughtUpAtObservation || first.AppliedEvents != 1 ||
		!first.BudgetExhausted {
		t.Fatalf("initial page unexpectedly declared pass complete: %+v err=%v", first, err)
	}
	// A new COMMIT to the earlier stream lands strictly behind the
	// keyset cursor. It MUST be recovered after the next pass wraps.
	commitFixture(t, pool, keyA, 1, "catchup-late-a",
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})
	next, err := p.CatchUpProjectionPages(ctx, pool, scope, first.NextAfterAggregateID, budget)
	if err != nil || next.EndedKeyspacePass ||
		next.NextAfterAggregateID != keyB.AggregateID ||
		next.AppliedEvents != 1 || next.CaughtUpAtObservation {
		t.Fatalf("second page unexpectedly lost later key: %+v err=%v", next, err)
	}
	wrap, err := p.CatchUpProjectionPages(ctx, pool, scope, next.NextAfterAggregateID, budget)
	if err != nil || !wrap.EndedKeyspacePass || wrap.CaughtUpAtObservation ||
		wrap.CompletedPasses != 1 || wrap.NextAfterAggregateID != "" ||
		wrap.LastLag.LaggingStreams != 1 || wrap.LastLag.LaggingEvents != 1 {
		t.Fatalf("late earlier-key COMMIT wrongly treated as complete: %+v err=%v", wrap, err)
	}
	caught, err := p.CatchUpProjectionPages(ctx, pool, scope, "",
		catchUpBudget(3, 1, 1))
	if err != nil || !caught.CaughtUpAtObservation ||
		caught.AppliedEvents != 1 || caught.LastLag.LaggingEvents != 0 {
		t.Fatalf("new pass stranded committed earlier key: %+v err=%v", caught, err)
	}
	var projectedForeign int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_test_gen_view "+
		"WHERE org_id=$1 AND generation=$2",
		foreign.OrganizationID, p.Generation).Scan(&projectedForeign); err != nil ||
		projectedForeign != 0 {
		t.Fatalf("foreign tenant projected: n=%d err=%v", projectedForeign, err)
	}
	// Another generation's absent checkpoints must not alter this scoped
	// current-generation observation.
	p.Generation = 23
	unrebuilt, err := p.ObserveProjectionLag(ctx, pool, scope)
	if err != nil || unrebuilt.CaughtUp || unrebuilt.LaggingEvents != 3 ||
		unrebuilt.LaggingStreams != 2 {
		t.Fatalf("generation scope leaked: %+v err=%v", unrebuilt, err)
	}
}

func TestESGO01q_FailureCarriesCommittedResumeCursor(t *testing.T) {
	pool := poolForTest(t)
	a, b, c := fixtureKey("catchup-fail-a"),
		fixtureKey("catchup-fail-b"), fixtureKey("catchup-fail-c")
	for _, key := range []AggregateKey{a, b, c} {
		commitFixture(t, pool, key, 0, "catchup-fail-commit-"+key.AggregateID,
			invite("reader"))
	}
	p := fixtureGenerationProjector(24)
	scope := ProjectionScope{
		Projector: p.Name, OrganizationID: a.OrganizationID,
		AggregateType: a.AggregateType,
	}
	calls := 0
	cause := &pgconn.PgError{Code: "23514", Message: "injected halfway through projector pass"}
	p.BeforeCheckpoint = func() error {
		calls++
		if calls == 2 {
			return cause
		}
		return nil
	}
	fail, err := p.CatchUpProjectionPages(ctx, pool, scope, "",
		catchUpBudget(4, 3, 1))
	if err == nil || fail.CaughtUpAtObservation ||
		fail.CompletedPasses != 0 || fail.EndedKeyspacePass ||
		fail.ScannedStreams != 1 || fail.AppliedEvents != 1 ||
		fail.NextAfterAggregateID != a.AggregateID {
		t.Fatalf("partial failure erased committed cursor or faked catch-up: %+v err=%v", fail, err)
	}
	requireProjectionStreamError(t, err, b, cause)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr != cause {
		t.Fatalf("catch-up lost the original PostgreSQL error: %v", err)
	}
	var bView int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_test_gen_view "+
		"WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND generation=$4",
		b.OrganizationID, b.AggregateType, b.AggregateID, p.Generation).
		Scan(&bView); err != nil || bView != 0 {
		t.Fatalf("failed transaction leaked view B: %d, %v", bView, err)
	}
	p.BeforeCheckpoint = nil
	resume, err := p.CatchUpProjectionPages(ctx, pool, scope, fail.NextAfterAggregateID,
		catchUpBudget(4, 3, 1))
	if err != nil || !resume.CaughtUpAtObservation ||
		resume.AppliedEvents != 2 || resume.ScannedStreams != 2 ||
		resume.CompletedPasses != 1 {
		t.Fatalf("resume lost or replayed committed streams: %+v err=%v", resume, err)
	}
	var checkpointCount int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_checkpoints "+
		"WHERE org_id=$1 AND aggregate_type=$2 AND projector=$3 AND generation=$4",
		a.OrganizationID, a.AggregateType, p.Name, p.Generation).Scan(&checkpointCount); err != nil ||
		checkpointCount != 3 {
		t.Fatalf("expected one checkpoint per stream: n=%d err=%v", checkpointCount, err)
	}
}

func TestESGO01q_InvalidBudgetsCancellationAndCorruptCheckpoints(t *testing.T) {
	pool := poolForTest(t)
	p := fixtureGenerationProjector(25)
	key := fixtureKey("catchup-corrupt")
	scope := ProjectionScope{
		Projector: p.Name, OrganizationID: key.OrganizationID,
		AggregateType: key.AggregateType,
	}
	for _, budget := range []ProjectionCatchUpBudget{
		{}, catchUpBudget(0, 1, 1),
		catchUpBudget(MaxProjectionCatchUpPages+1, 1, 1),
		catchUpBudget(1, 0, 1),
		catchUpBudget(1, MaxProjectionSweepStreams+1, 1),
		catchUpBudget(1, 1, 0),
		catchUpBudget(1, 1, MaxProjectionPageEvents+1),
	} {
		if _, err := p.CatchUpProjectionPages(ctx, pool, scope, "", budget); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("accepted invalid catch-up budget %+v: %v", budget, err)
		}
	}
	bad := scope
	bad.OrganizationID = ""
	if _, err := p.ObserveProjectionLag(ctx, pool, bad); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("empty scope accepted: %v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := p.CatchUpProjectionPages(canceled, pool, scope, "",
		catchUpBudget(1, 1, 1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel ignored: %v", err)
	}
	commitFixture(t, pool, key, 0, "catchup-corrupt-commit", invite("reader"))
	if _, err := pool.Exec(ctx, "INSERT INTO es_checkpoints"+
		"(projector,generation,org_id,aggregate_type,aggregate_id,last_version) "+
		"VALUES($1,$2,$3,$4,$5,9)", p.Name, p.Generation,
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	if observation, err := p.ObserveProjectionLag(ctx, pool, scope); !errors.Is(err, ErrEventGap) || observation.CaughtUp {
		t.Fatalf("checkpoint ahead of committed head was accepted: %+v err=%v", observation, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE es_checkpoints SET last_version=1 "+
		"WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id=$5",
		p.Name, p.Generation, key.OrganizationID, key.AggregateType,
		key.AggregateID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO es_checkpoints"+
		"(projector,generation,org_id,aggregate_type,aggregate_id,last_version) "+
		"VALUES($1,$2,$3,$4,$5,1)", p.Name, p.Generation,
		key.OrganizationID, key.AggregateType, "catchup-orphan"); err != nil {
		t.Fatal(err)
	}
	if observation, err := p.ObserveProjectionLag(ctx, pool, scope); !errors.Is(err, ErrEventGap) || observation.CaughtUp {
		t.Fatalf("orphan checkpoint accepted as healthy: %+v err=%v", observation, err)
	}
}
