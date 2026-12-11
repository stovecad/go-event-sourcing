package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestESRefactorR12_SharedCheckpointPreservesLegacyAndPageGranularity(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("r12-shared-checkpoint")
	commitFixture(t, pool, key, 0, "r12-shared-commit", invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)},
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"teacher"}`)},
		Event{Type: "MembershipRevoked", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})
	p := fixtureProjector(key.AggregateType, false)
	var batches [][]int64
	apply := p.Apply
	p.Apply = func(ctx context.Context, tx pgx.Tx, key AggregateKey, events []EventEnvelope) error {
		versions := make([]int64, 0, len(events))
		for _, event := range events {
			versions = append(versions, event.StreamVersion)
		}
		batches = append(batches, versions)
		return apply(ctx, tx, key, events)
	}
	if n, err := p.ProjectStreamPage(ctx, pool, key, 1); err != nil || n != 1 {
		t.Fatalf("page failed: %d %v", n, err)
	}
	if n, err := p.ProjectStream(ctx, pool, key); err != nil || n != 3 {
		t.Fatalf("legacy suffix failed: %d %v", n, err)
	}
	if n, err := p.ProjectStreamPage(ctx, pool, key, 2); err != nil || n != 0 {
		t.Fatalf("page retry duplicated work: %d %v", n, err)
	}
	if n, err := p.ProjectStream(ctx, pool, key); err != nil || n != 0 {
		t.Fatalf("legacy retry duplicated work: %d %v", n, err)
	}
	if !reflect.DeepEqual(batches, [][]int64{{1}, {2, 3, 4}}) {
		t.Fatalf("callback granularity changed: %v", batches)
	}
	_, events, outbox, cp := state(t, pool, key)
	if events != 4 || outbox != 4 || cp != 4 {
		t.Fatalf("source/checkpoint changed: %d/%d/%d", events, outbox, cp)
	}
	var status, role string
	if err := pool.QueryRow(ctx, "SELECT status,role FROM es_test_member_view WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3",
		key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&status, &role); err != nil || status != "revoked" || role != "teacher" {
		t.Fatalf("wrong view: %s/%s %v", status, role, err)
	}
}

func TestESRefactorR12_SharedTransactionCancelAndRetryAcrossModes(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("r12-cancel")
	commitFixture(t, pool, key, 0, "r12-cancel-commit", invite("reader"))
	p := fixtureProjector(key.AggregateType, false)
	apply := p.Apply
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	p.Apply = func(ctx context.Context, tx pgx.Tx, key AggregateKey, events []EventEnvelope) error {
		if err := apply(ctx, tx, key, events); err != nil {
			return err
		}
		cancel()
		return nil
	}
	if n, err := p.ProjectStream(canceled, pool, key); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled legacy apply committed: %d %v", n, err)
	}
	for _, table := range []string{"es_checkpoints", "es_test_member_view"} {
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&count); err != nil || count != 0 {
			t.Fatalf("cancellation persisted %s: %d %v", table, count, err)
		}
	}
	p.Apply = apply
	if n, err := p.ProjectStreamPage(ctx, pool, key, 1); err != nil || n != 1 {
		t.Fatalf("page retry failed: %d %v", n, err)
	}
	_, events, outbox, cp := state(t, pool, key)
	if events != 1 || outbox != 1 || cp != 1 {
		t.Fatalf("retry changed source: %d/%d/%d", events, outbox, cp)
	}
}

func TestProjectorCheckpointUsesVerifiedPageBeforeApply(t *testing.T) {
	pool := poolForTest(t)
	for _, mode := range []string{"legacy", "paged"} {
		t.Run(mode, func(t *testing.T) {
			key := fixtureKey("checkpoint-callback-" + mode)
			commitFixture(t, pool, key, 0, "checkpoint-callback-"+mode, invite("reader"),
				Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})
			p := fixtureProjector(key.AggregateType, false)
			apply := p.Apply
			p.Apply = func(ctx context.Context, tx pgx.Tx, key AggregateKey, events []EventEnvelope) error {
				if err := apply(ctx, tx, key, events); err != nil {
					return err
				}
				slices.Reverse(events)
				return nil
			}
			project := func() (int, error) {
				if mode == "legacy" {
					return p.ProjectStream(ctx, pool, key)
				}
				return p.ProjectStreamPage(ctx, pool, key, 2)
			}
			if n, err := project(); err != nil || n != 2 {
				t.Fatalf("project two events: n=%d err=%v", n, err)
			}
			if n, err := project(); err != nil || n != 0 {
				t.Fatalf("already applied events were offered again: n=%d err=%v", n, err)
			}
			_, _, _, checkpoint := state(t, pool, key)
			if checkpoint != 2 {
				t.Fatalf("checkpoint=%d, want 2", checkpoint)
			}
		})
	}
}

func TestLegacyProjectorDoesNotCreateCheckpointWithoutSource(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("project-before-first-event")
	p := fixtureProjector(key.AggregateType, false)
	scope := ProjectionScope{Projector: p.Name, OrganizationID: key.OrganizationID, AggregateType: key.AggregateType}
	if n, err := p.ProjectStream(ctx, pool, key); err != nil || n != 0 {
		t.Fatalf("project never-created stream: n=%d err=%v", n, err)
	}
	if lag, err := p.ObserveProjectionLag(ctx, pool, scope); err != nil || !lag.CaughtUp {
		t.Fatalf("projecting a missing stream left an orphan checkpoint: lag=%+v err=%v", lag, err)
	}
	commitFixture(t, pool, key, 0, "project-after-first-event", invite("reader"))
	if n, err := p.ProjectStream(ctx, pool, key); err != nil || n != 1 {
		t.Fatalf("project first committed event: n=%d err=%v", n, err)
	}

	empty := fixtureKey("project-existing-empty-head")
	if _, err := pool.Exec(ctx, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) VALUES($1,$2,$3,0)",
		empty.OrganizationID, empty.AggregateType, empty.AggregateID); err != nil {
		t.Fatal(err)
	}
	if n, err := p.ProjectStream(ctx, pool, empty); err != nil || n != 0 {
		t.Fatalf("project existing empty stream: n=%d err=%v", n, err)
	}
	if err := fixtureActivate(t, pool, scope, 0, p.Generation); err != nil {
		t.Fatalf("existing empty head did not acquire its checkpoint: %v", err)
	}

	orphan := fixtureKey("project-existing-orphan-checkpoint")
	if _, err := pool.Exec(ctx, "INSERT INTO es_checkpoints(projector,generation,org_id,aggregate_type,aggregate_id,last_version) VALUES($1,$2,$3,$4,$5,0)",
		p.Name, p.Generation, orphan.OrganizationID, orphan.AggregateType, orphan.AggregateID); err != nil {
		t.Fatal(err)
	}
	if n, err := p.ProjectStream(ctx, pool, orphan); n != 0 || !errors.Is(err, ErrEventGap) {
		t.Fatalf("existing orphan checkpoint was accepted: n=%d err=%v", n, err)
	}
}
