package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func replayFixtureScope(key AggregateKey) ProjectionScope {
	return ProjectionScope{
		Projector:      "membership-generation",
		OrganizationID: key.OrganizationID,
		AggregateType:  key.AggregateType,
	}
}

func TestESGO01i_ExplicitResumeAndDistinctPassCompletion(t *testing.T) {
	pool := poolForTest(t)
	keys := []AggregateKey{
		fixtureKey("replay-01-a"), fixtureKey("replay-01-b"),
		fixtureKey("replay-01-c"),
	}
	for _, key := range keys {
		commitFixture(t, pool, key, 0, "replay-controller-"+key.AggregateID,
			invite("reader"),
			Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage("{}")})
	}
	foreign := AggregateKey{OrganizationID: "org_B", AggregateType: keys[0].AggregateType, AggregateID: "replay-01-foreign"}
	commitFixture(t, pool, foreign, 0, "replay-controller-foreign", invite("secret"))

	scope := replayFixtureScope(keys[0])
	live := fixtureGenerationProjector(1)
	for _, key := range keys {
		if n, err := live.ProjectStreamPage(ctx, pool, key, 2); err != nil || n != 2 {
			t.Fatalf("live setup %s: %d %v", key.AggregateID, n, err)
		}
	}
	if err := fixtureActivate(t, pool, scope, 0, 1); err != nil {
		t.Fatal(err)
	}
	controller := ProjectionReplayController{Projector: fixtureGenerationProjector(2), Scope: scope}
	options := ProjectionReplayOptions{StreamLimit: 2, EventLimit: 1, MaxPages: 1}
	var aggregatePages, eventCount, passes int
	var prior *ProjectionReplayCursor
	for step := 1; step <= 4; step++ {
		options.Cursor = prior
		got, err := controller.Run(ctx, pool, options)
		if err != nil {
			t.Fatalf("replay step %d: %v", step, err)
		}
		if got.Pages != 1 || got.Cursor.Generation != 2 || got.Cursor.Scope != scope {
			t.Fatalf("invalid step %d: %+v", step, got)
		}
		aggregatePages += got.ScannedStreams
		eventCount += got.AppliedEvents
		passes += got.Passes
		switch step {
		case 1, 3:
			if got.EndOfPass || got.Completed || !got.BudgetExhausted ||
				got.Cursor.AfterAggregateID != keys[1].AggregateID {
				t.Fatalf("step %d false pass/completion: %+v", step, got)
			}
		case 2:
			// End of keyspace does NOT imply caught up: a second event
			// remains on every stream.
			if !got.EndOfPass || got.Completed || !got.BudgetExhausted ||
				got.Cursor.AfterAggregateID != "" ||
				got.LaggingStreams != 3 || got.RemainingEvents != 3 {
				t.Fatalf("step %d conflated end-of-pass with completion: %+v", step, got)
			}
		case 4:
			if !got.EndOfPass || !got.Completed || got.BudgetExhausted ||
				got.RemainingEvents != 0 || got.LaggingStreams != 0 ||
				got.Cursor.AfterAggregateID != "" {
				t.Fatalf("step %d failed to finish: %+v", step, got)
			}
			// A separate invocation after catch-up may observe an idle
			// scan; there is no implicit cutover or background loop.
		default:
			t.Fatalf("unexpected extra scan pass %d", step)
		}
		position := got.Cursor
		prior = &position
	}
	if eventCount != 6 || aggregatePages != 6 || passes != 2 {
		t.Fatalf("unexpected progress totals: events=%d streams=%d passes=%d",
			eventCount, aggregatePages, passes)
	}
	if active, err := fixtureActive(t, pool, scope); err != nil || active != 1 {
		t.Fatalf("replay auto-activated shadow: active=%d err=%v", active, err)
	}
	var foreignViews, totalViews, sourceCount, outboxCount int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_test_gen_view WHERE org_id=$1 AND generation=2",
		foreign.OrganizationID).Scan(&foreignViews); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_test_gen_view WHERE org_id=$1 AND generation=2",
		keys[0].OrganizationID).Scan(&totalViews); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_stored_events").Scan(&sourceCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_outbox").Scan(&outboxCount); err != nil {
		t.Fatal(err)
	}
	if foreignViews != 0 || totalViews != 3 || sourceCount != 7 || outboxCount != 7 {
		t.Fatalf("replay leaked tenant or changed source/outbox: foreign=%d views=%d source=%d outbox=%d",
			foreignViews, totalViews, sourceCount, outboxCount)
	}
}

func TestESGO01i_ResumeOnlyFromCommittedCursorAfterFailure(t *testing.T) {
	pool := poolForTest(t)
	a, b := fixtureKey("replay-fail-a"), fixtureKey("replay-fail-b")
	commitFixture(t, pool, a, 0, "replay-fail-a-commit", invite("reader"))
	commitFixture(t, pool, b, 0, "replay-fail-b-commit", invite("teacher"))
	p := fixtureGenerationProjector(3)
	failCalls := 0
	cause := errors.New("injected failure: do not persist failed stream")
	p.BeforeCheckpoint = func() error {
		failCalls++
		if failCalls == 2 {
			return cause
		}
		return nil
	}
	controller := ProjectionReplayController{Projector: p, Scope: replayFixtureScope(a)}
	opts := ProjectionReplayOptions{StreamLimit: 2, EventLimit: 1, MaxPages: 1}
	report, err := controller.Run(ctx, pool, opts)
	if err == nil || report.Pages != 1 || report.ScannedStreams != 1 ||
		report.AppliedEvents != 1 || report.Cursor.AfterAggregateID != a.AggregateID ||
		report.Completed || report.EndOfPass {
		t.Fatalf("failed page did not preserve committed cursor: %+v err=%v", report, err)
	}
	requireProjectionStreamError(t, err, b, cause)
	var bViews, bCheckpoint int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_test_gen_view WHERE aggregate_id=$1 AND generation=3",
		b.AggregateID).Scan(&bViews); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_checkpoints WHERE aggregate_id=$1 AND generation=3",
		b.AggregateID).Scan(&bCheckpoint); err != nil {
		t.Fatal(err)
	}
	if bViews != 0 || bCheckpoint != 0 {
		t.Fatalf("failed read model or checkpoint survived: views=%d checkpoint=%d", bViews, bCheckpoint)
	}
	p.BeforeCheckpoint = nil
	controller.Projector = p
	opts.Cursor = &report.Cursor
	recovered, err := controller.Run(ctx, pool, opts)
	if err != nil || !recovered.Completed || recovered.AppliedEvents != 1 ||
		recovered.Cursor.AfterAggregateID != "" || recovered.RemainingEvents != 0 {
		t.Fatalf("resumed failed stream incorrectly: %+v err=%v", recovered, err)
	}
}

func TestESGO01i_PageTimeoutAndContextCancelFailClosed(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("replay-timeout")
	commitFixture(t, pool, key, 0, "replay-timeout-commit", invite("reader"))
	projector := fixtureGenerationProjector(4)
	original := projector.Apply
	projector.Apply = func(ctx context.Context, tx pgx.Tx, key AggregateKey, events []EventEnvelope) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
			return original(ctx, tx, key, events)
		}
	}
	controller := ProjectionReplayController{Projector: projector, Scope: replayFixtureScope(key)}
	opts := ProjectionReplayOptions{StreamLimit: 1, EventLimit: 1, MaxPages: 1, PageTimeout: 30 * time.Millisecond}
	report, err := controller.Run(ctx, pool, opts)
	if !errors.Is(err, context.DeadlineExceeded) || report.Completed ||
		report.AppliedEvents != 0 || report.Cursor.AfterAggregateID != "" {
		t.Fatalf("timed-out page claimed progress: %+v err=%v", report, err)
	}
	var views, checkpoints int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_test_gen_view WHERE generation=4").Scan(&views); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_checkpoints WHERE generation=4").Scan(&checkpoints); err != nil {
		t.Fatal(err)
	}
	if views != 0 || checkpoints != 0 {
		t.Fatalf("failed page persisted partial work: views=%d checkpoint=%d", views, checkpoints)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if result, err := controller.Run(canceled, pool, opts); !errors.Is(err, context.Canceled) ||
		result.AppliedEvents != 0 {
		t.Fatalf("pre-canceled replay executed: %+v err=%v", result, err)
	}
	projector.Apply = original
	controller.Projector = projector
	opts.PageTimeout = 0
	success, err := controller.Run(ctx, pool, opts)
	// With StreamLimit=1 and exactly one matching stream, the first
	// successful page is NOT EndOfPass; we must check the next keyset
	// page instead of falsely reporting completion.
	if err != nil || success.Completed || !success.BudgetExhausted ||
		success.AppliedEvents != 1 || success.Cursor.AfterAggregateID != key.AggregateID {
		t.Fatalf("retry after timeout failed or falsely completed: %+v err=%v", success, err)
	}
	opts.Cursor = &success.Cursor
	confirmed, err := controller.Run(ctx, pool, opts)
	if err != nil || !confirmed.Completed || confirmed.AppliedEvents != 0 ||
		confirmed.RemainingEvents != 0 || !confirmed.EndOfPass {
		t.Fatalf("empty follow-up keyset page did not confirm catch-up: %+v err=%v", confirmed, err)
	}
}

func TestESGO01i_CursorIsolationActiveGenerationAndBudgetGuards(t *testing.T) {
	pool := poolForTest(t)
	p := fixtureGenerationProjector(5)
	scope := replayFixtureScope(fixtureKey("replay-validation"))
	controller := ProjectionReplayController{Projector: p, Scope: scope}
	good := ProjectionReplayOptions{StreamLimit: 1, EventLimit: 1, MaxPages: 1}
	for i, bad := range []ProjectionReplayOptions{
		{StreamLimit: 0, EventLimit: 1, MaxPages: 1},
		{StreamLimit: 1, EventLimit: 0, MaxPages: 1},
		{StreamLimit: 1, EventLimit: 1, MaxPages: 0},
		{StreamLimit: MaxProjectionSweepStreams + 1, EventLimit: 1, MaxPages: 1},
		{StreamLimit: 1, EventLimit: MaxProjectionPageEvents + 1, MaxPages: 1},
		{StreamLimit: 1, EventLimit: 1, MaxPages: 1025},
		{StreamLimit: 1, EventLimit: 1, MaxPages: 1, PageTimeout: -time.Second},
		{StreamLimit: 1, EventLimit: 1, MaxPages: 1, PageTimeout: 11 * time.Minute},
		{StreamLimit: 1, EventLimit: 1, MaxPages: 1,
			Cursor: &ProjectionReplayCursor{Scope: ProjectionScope{
				Projector: scope.Projector, OrganizationID: "org_B", AggregateType: scope.AggregateType},
				Generation: 5}},
		{StreamLimit: 1, EventLimit: 1, MaxPages: 1,
			Cursor: &ProjectionReplayCursor{Scope: scope, Generation: 6}},
	} {
		if _, err := controller.Run(ctx, pool, bad); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid option #%d accepted: %v", i, err)
		}
	}
	key := fixtureKey("replay-active")
	commitFixture(t, pool, key, 0, "replay-active-commit", invite("reader"))
	scope = replayFixtureScope(key)
	controller.Scope = scope
	if _, err := controller.Run(ctx, pool, good); err != nil {
		t.Fatalf("initial shadow build failed: %v", err)
	}
	if err := fixtureActivate(t, pool, scope, 0, 5); err != nil {
		t.Fatal(err)
	}
	if _, err := controller.Run(ctx, pool, good); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("active generation replay allowed: %v", err)
	}
}
