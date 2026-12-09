package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

func readRestored(t *testing.T, ctx context.Context, p *pgxpool.Pool, s scope, store es.Store) (*es.AggregateRoot[state], error) {
	t.Helper()
	tx, err := p.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(ctx, tx)
	root, restoreErr := restore(ctx, tx, s, store)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal("read-only restore transaction", err)
	}
	return root, restoreErr
}

func TestPM01BP2ARestoreAbsentVersusZeroHead(t *testing.T) {
	p := pgtest.Open(t)
	ctx := testContext(t)
	s, store := testScope(), storeFor(t)
	before := inventory(t, ctx, p, s)
	root, err := readRestored(t, ctx, p, s, store)
	if err != nil || root == nil || root.Version() != 0 || len(root.PendingEvents()) != 0 {
		t.Fatal("absent stream", err)
	}
	if v, err := root.State(); err != nil || v != (state{Scope: s}) {
		t.Fatal("absent state", err)
	}
	unchanged(t, ctx, p, s, before)
	expect(t, ctx, p, totals{})

	// Inject only the invalid head in this disposable fixture.
	_, err = p.Exec(ctx, `INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version)
VALUES($1,$2,$3,0)`, s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := inventory(t, ctx, p, s)
	root, err = readRestored(t, ctx, p, s, store)
	if root != nil || !errors.Is(err, inconsistent) {
		t.Fatal("existing zero head accepted", err)
	}
	headIs(t, ctx, p, s, 0)
	unchanged(t, ctx, p, s, corrupt)
	expect(t, ctx, p, totals{1, 0, 0, 0, 0, 0})
	t.Log("PM01B_P2_A_ABSENT_VS_ZERO_HEAD PASS")
}

func TestPM01BP2BObserveEvidence(t *testing.T) {
	for _, kind := range []string{"missing", "mismatched", "historical-duplicate"} {
		t.Run(kind, func(t *testing.T) {
			p := pgtest.Open(t)
			ctx := testContext(t)
			store, s := storeFor(t), testScope()
			first := run(t, ctx, p, store, s, cmd("first", start, 0, es.TimerRef{}, future), nil)
			c := cmd("observe", observe, 1, es.TimerRef{}, "")
			k := first.State.Ref.Key
			if kind == "historical-duplicate" {
				original := run(t, ctx, p, store, s, c, nil)
				if original.Version != 1 || original.State != first.State || original.EventID != first.EventID || original.Commit != "" {
					t.Fatal("original no-op evidence")
				}
				two := run(t, ctx, p, store, s, cmd("move", reschedule, 1, first.State.Ref, past), nil)
				status(t, ctx, p, first.State.Ref, "superseded")
				status(t, ctx, p, two.State.Ref, "pending")
				before := inventory(t, ctx, p, s)
				if got := run(t, ctx, p, store, s, c, nil); got != original {
					t.Fatal("historical Observe substituted current version/generation")
				}
				tx := begin(t, ctx, p)
				got, err := recoverOutcome(ctx, tx, store, s, c, allowed(s))
				if err != nil || got == nil || *got != original {
					t.Fatal("historical Observe recovery", err)
				}
				if err := tx.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				unchanged(t, ctx, p, s, before)
				headIs(t, ctx, p, s, 2)
				expect(t, ctx, p, totals{1, 2, 2, 2, 3, 2})
				t.Log("PM01B_P2_B_HISTORICAL_OBSERVE PASS")
				return
			}

			// Deliberate corruption, not a supported writer or repair path.
			sql := `DELETE FROM es_timers WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4`
			if kind == "mismatched" {
				sql = `UPDATE es_timers SET command_type='WrongCommand'
WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4`
			}
			tag, err := p.Exec(ctx, sql, k.ProducerContext, k.OrganizationID, k.TimerID, first.State.Ref.Generation)
			if err != nil || tag.RowsAffected() != 1 {
				t.Fatal("fixture corruption", err)
			}
			before := inventory(t, ctx, p, s)
			tx := begin(t, ctx, p)
			pending, err := stage(ctx, tx, store, s, c, allowed(s), nil)
			if !errors.Is(err, inconsistent) || pending.root != nil || pending.result != (outcome{}) || len(pending.events) != 0 || pending.claim != nil {
				t.Fatal("new Observe returned tentative outcome", err)
			}
			var one int
			if err := tx.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
				t.Fatal("expected healthy SQL rejection", err)
			}
			unchanged(t, ctx, tx, s, before)
			if err := tx.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			if got, err := execute(ctx, p, store, s, c, allowed(s), nil); !errors.Is(err, inconsistent) || got != (outcome{}) {
				t.Fatal("Observe returned a result", err)
			}
			unchanged(t, ctx, p, s, before)
			headIs(t, ctx, p, s, 1)
			n := 1
			if kind == "missing" {
				n = 0
			}
			expect(t, ctx, p, totals{1, 1, 1, 1, 1, n})
			t.Log("PM01B_P2_B_OBSERVE_CORRUPTION_REJECTED PASS")
		})
	}
}

// Replay-only fixture, not a supported process writer. Seed a legal typed
// state history using the public AggregateRoot/Store bridge in bounded
// batches. No fake timer/receipt history or claimed process command commit.
func seedReplay(t *testing.T, ctx context.Context, p *pgxpool.Pool, store es.Store, root *es.AggregateRoot[state], target int64) state {
	t.Helper()
	before, err := root.State()
	if err != nil {
		t.Fatal(err)
	}
	for v := root.Version(); v < target; v++ {
		kind, ref := reschedule, before.Ref
		if v == 0 {
			kind, ref = start, es.TimerRef{}
		}
		after, err := transition(before, kind, ref, future)
		if err != nil {
			t.Fatal("seed transition", err)
		}
		event, err := codec.Encode(change{Kind: kind, Before: before, After: after})
		if err != nil {
			t.Fatal(err)
		}
		if err := root.Record(event); err != nil {
			t.Fatal(err)
		}
		before = after
	}
	tx := begin(t, ctx, p)
	id := fmt.Sprintf("replay-fixture-%d", target)
	stored, err := es.AppendAggregatePendingWithinTx(ctx, tx, store, root, es.EventMetadata{CommitID: id, CommandID: id, ActorID: "fixture"})
	if err != nil {
		t.Fatal("seed append", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal("seed commit", err)
	}
	if err := root.AcceptCommitted(stored); err != nil || root.Version() != target {
		t.Fatal("seed ACK", err)
	}
	return before
}

func TestPM01BP2DReplayTotalBudget(t *testing.T) {
	p := pgtest.Open(t)
	ctx := testContext(t)
	store, s := storeFor(t), testScope()
	seed, err := newRoot(s, store)
	if err != nil {
		t.Fatal(err)
	}
	// 33 crosses the 32-event page boundary; 256 is the exact total limit.
	for _, limit := range []int64{33, 256} {
		want := seedReplay(t, ctx, p, store, seed, limit)
		before := inventory(t, ctx, p, s)
		root, err := readRestored(t, ctx, p, s, storeFor(t))
		if err != nil || root == nil || root.Version() != limit || len(root.PendingEvents()) != 0 {
			t.Fatal("complete multipage restore", limit, err)
		}
		if got, err := root.State(); err != nil || got != want || got.Ref.Generation != limit {
			t.Fatal("multipage state", limit, err)
		}
		unchanged(t, ctx, p, s, before)
		headIs(t, ctx, p, s, limit)
		expect(t, ctx, p, totals{1, int(limit), int(limit), 0, 0, 0})
	}
	seedReplay(t, ctx, p, store, seed, 257)
	// Isolate cumulative event exhaustion from byte exhaustion.
	var size int64
	err = p.QueryRow(ctx, `SELECT sum(octet_length(payload::text)) FROM es_stored_events
WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3`, s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID).Scan(&size)
	if err != nil || size <= 0 || size >= 2<<20 {
		t.Fatal("fixture byte budget", size, err)
	}
	before := inventory(t, ctx, p, s)
	root, err := readRestored(t, ctx, p, s, storeFor(t))
	if root != nil || !errors.Is(err, es.ErrReplayBudgetExceeded) {
		t.Fatal("cumulative replay limit exposed incomplete root", err)
	}
	unchanged(t, ctx, p, s, before)
	headIs(t, ctx, p, s, 257)
	expect(t, ctx, p, totals{1, 257, 257, 0, 0, 0})
	t.Log("PM01B_P2_D_MULTIPAGE_33_256_257 PASS")
}

func TestPM01BP2EInverseFiringContradiction(t *testing.T) {
	p := pgtest.Open(t)
	ctx := testContext(t)
	store, s := storeFor(t), testScope()
	first := run(t, ctx, p, store, s, cmd("first", start, 0, es.TimerRef{}, past), nil)
	cl := claimDue(t, ctx, p, worker(s, 0))
	c := cmd(cl.CommandID(), expire, 1, cl.Ref(), past)
	original := run(t, ctx, p, store, s, c, cl)
	status(t, ctx, p, first.State.Ref, "completed")
	if got := run(t, ctx, p, store, s, c, nil); got != original {
		t.Fatal("valid original receipt precondition")
	}

	// Deliberately contradict only the status of the exact immutable
	// generation, retaining the matching original event and receipt.
	k := cl.Ref().Key
	tag, err := p.Exec(ctx, `UPDATE es_timers SET status='pending'
WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4 AND status='completed'`,
		k.ProducerContext, k.OrganizationID, k.TimerID, cl.Ref().Generation)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatal("inverse corruption fixture", err)
	}
	status(t, ctx, p, cl.Ref(), "pending")
	before := inventory(t, ctx, p, s)
	tx := begin(t, ctx, p)
	// Prove receipt and immutable generation still match before exercising
	// both rejection paths. Only the completion status is contradictory.
	got, err := receipt(ctx, tx, s, c)
	if err != nil || got == nil || *got != original {
		t.Fatal("matching receipt precondition", err)
	}
	ch, e, err := historical(ctx, tx, s, original.Version)
	if err != nil || ch.After != original.State || e.EventID != original.EventID || e.CommitID != original.Commit {
		t.Fatal("matching event precondition", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := execute(ctx, p, store, s, c, allowed(s), cl); !errors.Is(err, inconsistent) || got != (outcome{}) {
		t.Fatal("inverse contradiction duplicate accepted", err)
	}
	unchanged(t, ctx, p, s, before)
	recoveryTx := begin(t, ctx, p)
	got, err = recoverOutcome(ctx, recoveryTx, store, s, c, allowed(s))
	if got != nil || !errors.Is(err, inconsistent) {
		t.Fatal("inverse contradiction recovery accepted", err)
	}
	unchanged(t, ctx, recoveryTx, s, before)
	if err := recoveryTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// A rejected duplicate cannot expose any root/envelopes for local ACK.
	stageTx := begin(t, ctx, p)
	pending, err := stage(ctx, stageTx, store, s, c, allowed(s), cl)
	if !errors.Is(err, inconsistent) || pending.root != nil || len(pending.events) != 0 || pending.claim != nil || pending.result != (outcome{}) {
		t.Fatal("inverse contradiction exposed ACK material", err)
	}
	if err := stageTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	unchanged(t, ctx, p, s, before)
	headIs(t, ctx, p, s, 2)
	expect(t, ctx, p, totals{1, 2, 2, 2, 2, 1})
	t.Log("PM01B_P2_E_INVERSE_FIRING_CONTRADICTION PASS")
}
