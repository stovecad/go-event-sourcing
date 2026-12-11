package eventsourcing

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestESRefactorR13_LagProvenanceAndCutoverAcrossAllPaths(t *testing.T) {
	pool := poolForTest(t)
	p := fixtureGenerationProjector(31)
	key := fixtureKey("r13-provenance")
	scope := ProjectionScope{Projector: p.Name, OrganizationID: key.OrganizationID, AggregateType: key.AggregateType}
	commitFixture(t, pool, key, 0, "r13-provenance-commit", invite("reader"))
	if n, err := p.ProjectStreamPage(ctx, pool, key, 1); err != nil || n != 1 {
		t.Fatalf("setup projection: %d %v", n, err)
	}
	insertCheckpoint := func(org, id string, generation int, version int64) {
		t.Helper()
		if _, err := pool.Exec(ctx, "INSERT INTO es_checkpoints(projector,generation,org_id,aggregate_type,aggregate_id,last_version) VALUES($1,$2,$3,$4,$5,$6)",
			p.Name, generation, org, key.AggregateType, id, version); err != nil {
			t.Fatal(err)
		}
	}
	insertCheckpoint("org_B", "r13-orphan-foreign", p.Generation, 1)
	insertCheckpoint(key.OrganizationID, "r13-orphan-other-generation", p.Generation+1, 1)
	if lag, err := p.ObserveProjectionLag(ctx, pool, scope); err != nil || !lag.CaughtUp {
		t.Fatalf("foreign checkpoint affected scope: %+v %v", lag, err)
	}
	insertCheckpoint(key.OrganizationID, "r13-orphan-local", p.Generation, 1)
	if lag, err := p.ObserveProjectionLag(ctx, pool, scope); !errors.Is(err, ErrEventGap) || lag.CaughtUp {
		t.Fatalf("live lag accepted orphan: %+v %v", lag, err)
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := InspectProjectionLagWithinTx(ctx, tx, scope, p.Generation); !errors.Is(err, ErrEventGap) {
		t.Fatalf("operator accepted orphan: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	live, err := p.CatchUpProjectionPages(ctx, pool, scope, "", ProjectionCatchUpBudget{MaxPages: 1, StreamsPerPage: 2, EventsPerStreamPage: 1})
	if !errors.Is(err, ErrEventGap) || live.CaughtUpAtObservation || live.CompletedPasses != 0 {
		t.Fatalf("live pass falsely completed: %+v %v", live, err)
	}
	shadow, err := (ProjectionReplayController{Projector: p, Scope: scope}).Run(ctx, pool, ProjectionReplayOptions{MaxPages: 1, StreamLimit: 2, EventLimit: 1})
	if !errors.Is(err, ErrEventGap) || shadow.Completed || shadow.Passes != 0 {
		t.Fatalf("shadow pass falsely completed: %+v %v", shadow, err)
	}
	if err := fixtureActivate(t, pool, scope, 0, p.Generation); !errors.Is(err, ErrEventGap) {
		t.Fatalf("cutover accepted orphan: %v", err)
	}
	if _, err := fixtureActive(t, pool, scope); !errors.Is(err, ErrNoActiveProjection) {
		t.Fatalf("failed cutover published pointer: %v", err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM es_checkpoints WHERE projector=$1 AND generation=$2 AND org_id=$3 AND aggregate_type=$4 AND aggregate_id='r13-orphan-local'",
		p.Name, p.Generation, key.OrganizationID, key.AggregateType); err != nil {
		t.Fatal(err)
	}
	// Lag treats a zero head without checkpoint as no pending events.
	// Activation still requires an explicit checkpoint.
	empty := fixtureKey("r13-empty-head")
	if _, err := pool.Exec(ctx, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) VALUES($1,$2,$3,0)",
		empty.OrganizationID, empty.AggregateType, empty.AggregateID); err != nil {
		t.Fatal(err)
	}
	if lag, err := p.ObserveProjectionLag(ctx, pool, scope); err != nil || !lag.CaughtUp {
		t.Fatalf("empty head changed lag semantics: %+v %v", lag, err)
	}
	if err := fixtureActivate(t, pool, scope, 0, p.Generation); !errors.Is(err, ErrProjectionNotCaughtUp) {
		t.Fatalf("cutover relaxed explicit checkpoint requirement: %v", err)
	}
	if n, err := p.ProjectStreamPage(ctx, pool, empty, 1); err != nil || n != 0 {
		t.Fatalf("empty checkpoint creation failed: %d %v", n, err)
	}
	if err := fixtureActivate(t, pool, scope, 0, p.Generation); err != nil {
		t.Fatal(err)
	}
}

func TestShadowReplayInitializesEmptyCheckpointsBeforeCutover(t *testing.T) {
	pool := poolForTest(t)
	shadow := fixtureGenerationProjector(32)
	key := fixtureKey("shadow-empty-head")
	scope := replayFixtureScope(key)
	if _, err := pool.Exec(ctx, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) VALUES($1,$2,$3,0)",
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	if err := fixtureActivate(t, pool, scope, 0, shadow.Generation); !errors.Is(err, ErrProjectionNotCaughtUp) {
		t.Fatalf("activation should require an explicit checkpoint: %v", err)
	}
	shadow.Apply = func(context.Context, pgx.Tx, AggregateKey, []EventEnvelope) error {
		t.Fatal("shadow replay called the reducer for an empty stream")
		return nil
	}

	// A resumed pass may already be past an empty head that needs a
	// checkpoint. The end-of-pass observation must force another pass.
	controller := ProjectionReplayController{Projector: shadow, Scope: scope}
	partial, err := controller.Run(ctx, pool, ProjectionReplayOptions{
		StreamLimit: 2, EventLimit: 1, MaxPages: 1,
		Cursor: &ProjectionReplayCursor{Scope: scope, Generation: shadow.Generation, AfterAggregateID: key.AggregateID},
	})
	if err != nil || partial.Completed || !partial.BudgetExhausted || !partial.EndOfPass ||
		partial.LaggingStreams != 1 || partial.RemainingEvents != 0 || partial.Cursor.AfterAggregateID != "" {
		t.Fatalf("shadow replay missed empty head behind cursor: %+v err=%v", partial, err)
	}

	done, err := shadow.RebuildShadow(ctx, pool, scope, 2, 1, 1)
	if err != nil || !done.Completed || done.ScannedStreams != 1 || done.AppliedEvents != 0 {
		t.Fatalf("shadow replay failed to initialize the empty checkpoint: %+v err=%v", done, err)
	}
	if err := fixtureActivate(t, pool, scope, 0, shadow.Generation); err != nil {
		t.Fatalf("completed shadow failed to activate: %v", err)
	}
}
