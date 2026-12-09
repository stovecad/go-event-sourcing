package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// Fixture-only authority. An application must implement fresh real grants
// and hold their authoritative locks in this same transaction.
func allowed(want scope) authorize {
	return func(_ context.Context, _ pgx.Tx, s scope, actor string) error {
		if s != want || actor != "actor" {
			return es.ErrInvalidEvent
		}
		return nil
	}
}

func begin(t *testing.T, ctx context.Context, p *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := p.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rollback(ctx, tx) })
	return tx
}

func storeFor(t *testing.T) es.Store {
	t.Helper()
	s, err := newStore()
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func cmd(id, kind string, version int64, ref es.TimerRef, due string) command {
	return command{ID: id, Actor: "actor", Kind: kind, Expected: version, Ref: ref, Due: due}
}

func run(t *testing.T, ctx context.Context, p *pgxpool.Pool, store es.Store, s scope, c command, claim *es.TimerClaim) outcome {
	t.Helper()
	o, err := execute(ctx, p, store, s, c, allowed(s), claim)
	if err != nil {
		t.Fatal("execute", c.Kind, err)
	}
	return o
}

func prepare(t *testing.T, ctx context.Context, tx pgx.Tx, store es.Store, s scope, c command, claim *es.TimerClaim) staged {
	t.Helper()
	v, err := stage(ctx, tx, store, s, c, allowed(s), claim)
	if err != nil {
		t.Fatal("stage", c.Kind, err)
	}
	return v
}

type queryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

type totals struct {
	heads, events, outbox, intents, receipts, timers int
}

func counts(t *testing.T, ctx context.Context, q queryer) totals {
	t.Helper()
	var n totals
	err := q.QueryRow(ctx, `SELECT (SELECT count(*) FROM es_stream_heads),(SELECT count(*) FROM es_stored_events),
(SELECT count(*) FROM es_outbox),(SELECT count(*) FROM es_integration_events),
(SELECT count(*) FROM es_receipts),(SELECT count(*) FROM es_timers)`).
		Scan(&n.heads, &n.events, &n.outbox, &n.intents, &n.receipts, &n.timers)
	if err != nil {
		t.Fatal("inventory", err)
	}
	return n
}

func expect(t *testing.T, ctx context.Context, q queryer, want totals) {
	t.Helper()
	if n := counts(t, ctx, q); n != want {
		t.Fatalf("inventory: got %+v want %+v", n, want)
	}
}

// Exact full scoped rows, not counts or selected fields. One statement
// snapshot and stable ordering (fixture connections share time zone).
// Projector checkpoint writes and identity sequence gaps are intentionally
// excluded: neither represents a durable process mutation.
func inventory(t *testing.T, ctx context.Context, q queryer, s scope) string {
	t.Helper()
	var value string
	err := q.QueryRow(ctx, `WITH events AS (
 SELECT * FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3
)
SELECT jsonb_build_object(
 'heads', COALESCE((SELECT jsonb_agg(to_jsonb(h) ORDER BY h.head_version) FROM es_stream_heads h
  WHERE h.org_id=$1 AND h.aggregate_type=$2 AND h.aggregate_id=$3),'[]'::jsonb),
 'events', COALESCE((SELECT jsonb_agg(to_jsonb(e) ORDER BY e.stream_version) FROM events e),'[]'::jsonb),
 'outbox', COALESCE((SELECT jsonb_agg(to_jsonb(o) ORDER BY e.stream_version,o.outbox_id)
  FROM es_outbox o JOIN events e ON e.event_id=o.event_id),'[]'::jsonb),
 'intents', COALESCE((SELECT jsonb_agg(to_jsonb(i) ORDER BY e.stream_version,i.integration_ordinal)
  FROM es_integration_events i JOIN events e ON e.event_id=i.source_event_id),'[]'::jsonb),
 'receipts', COALESCE((SELECT jsonb_agg(to_jsonb(r) ORDER BY r.command_id) FROM es_receipts r
  WHERE r.org_id=$1 AND r.aggregate_type=$2 AND r.aggregate_id=$3),'[]'::jsonb),
 'timers', COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY t.generation) FROM es_timers t
  WHERE t.producer_context=$4 AND t.org_id=$1 AND t.timer_id=$5),'[]'::jsonb)
)::text`, s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID, s.Context, s.timer().Key.TimerID).Scan(&value)
	if err != nil {
		t.Fatal("exact inventory", err)
	}
	return value
}

func unchanged(t *testing.T, ctx context.Context, q queryer, s scope, want string) {
	t.Helper()
	if got := inventory(t, ctx, q, s); got != want {
		t.Fatal("exact scoped durable rows changed")
	}
}

func headIs(t *testing.T, ctx context.Context, q queryer, s scope, want int64) {
	t.Helper()
	var got int64
	err := q.QueryRow(ctx, `SELECT head_version FROM es_stream_heads
WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3`, s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID).Scan(&got)
	if err != nil || got != want {
		t.Fatalf("head_version: %d want %d: %v", got, want, err)
	}
}

func status(t *testing.T, ctx context.Context, q queryer, ref es.TimerRef, want string) {
	t.Helper()
	var got string
	err := q.QueryRow(ctx, `SELECT status FROM es_timers
WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4`,
		ref.Key.ProducerContext, ref.Key.OrganizationID, ref.Key.TimerID, ref.Generation).Scan(&got)
	if err != nil || got != want {
		t.Fatalf("timer generation %d: %s want %s: %v", ref.Generation, got, want, err)
	}
}

func worker(s scope, lease time.Duration) es.TimerWorker {
	return es.TimerWorker{ProducerContext: s.Context, OrganizationID: s.Key.OrganizationID, LeaseDuration: lease}
}

func claimDue(t *testing.T, ctx context.Context, p *pgxpool.Pool, w es.TimerWorker) *es.TimerClaim {
	t.Helper()
	c, err := w.ClaimDue(ctx, p)
	if err != nil || c == nil {
		t.Fatal("claim", err)
	}
	return c
}

func TestPM01BAtomicLifecycle(t *testing.T) {
	p := pgtest.Open(t)
	ctx := testContext(t)
	store, s := storeFor(t), testScope()
	initial := cmd("start", start, 0, es.TimerRef{}, future)
	tx := begin(t, ctx, p)
	stagedStart := prepare(t, ctx, tx, store, s, initial, nil)
	if stagedStart.root.Version() != 0 {
		t.Fatal("premature ACK")
	}
	expect(t, ctx, tx, totals{1, 1, 1, 1, 1, 1})
	expect(t, ctx, p, totals{})
	one, err := finish(ctx, tx, stagedStart)
	if err != nil || stagedStart.root.Version() != 1 {
		t.Fatal("physical commit/ACK", err)
	}
	expect(t, ctx, p, totals{1, 1, 1, 1, 1, 1})
	status(t, ctx, p, one.State.Ref, "pending")

	move := cmd("move", reschedule, 1, one.State.Ref, past)
	two := run(t, ctx, p, store, s, move, nil)
	if two.Version != 2 || two.State.Ref.Generation != 2 {
		t.Fatal("reschedule")
	}
	status(t, ctx, p, one.State.Ref, "superseded")
	status(t, ctx, p, two.State.Ref, "pending")
	expect(t, ctx, p, totals{1, 2, 2, 2, 2, 2})
	if original := run(t, ctx, p, store, s, initial, nil); original != one {
		t.Fatal("duplicate substituted latest generation")
	}
	cl := claimDue(t, ctx, p, worker(s, time.Minute))
	if cl.Ref() != two.State.Ref || cl.CommandID() != firingID(two.State.Ref) {
		t.Fatal("claim identity")
	}
	fire := cmd(cl.CommandID(), expire, 2, cl.Ref(), past)
	three := run(t, ctx, p, store, s, fire, cl)
	if three.State.Phase != expired || three.Version != 3 {
		t.Fatal("expire")
	}
	status(t, ctx, p, cl.Ref(), "completed")
	if original := run(t, ctx, p, store, s, move, nil); original != two {
		t.Fatal("duplicate reschedule after expiry")
	}
	if original := run(t, ctx, p, store, s, fire, nil); original != three {
		t.Fatal("duplicate firing without re-ACK")
	}
	noop := cmd("observe", observe, 3, es.TimerRef{}, "")
	four := run(t, ctx, p, store, s, noop, nil)
	if four.Version != 3 || four.EventID != three.EventID || four.Commit != "" || four.State != three.State {
		t.Fatal("receipt-only observation")
	}
	expect(t, ctx, p, totals{1, 3, 3, 3, 4, 2})
	if _, err := execute(ctx, p, store, s, cmd("reuse", start, 3, es.TimerRef{}, past), allowed(s), nil); err == nil {
		t.Fatal("terminal reuse")
	}
	if _, err := execute(ctx, p, store, s, cmd("stale", observe, 2, es.TimerRef{}, ""), allowed(s), nil); !errors.Is(err, es.ErrVersionConflict) {
		t.Fatal("stale no-op", err)
	}
	beforeReplay := inventory(t, ctx, p, s)
	headIs(t, ctx, p, s, 3)
	// Restart with a new registry/root, read only, no mapping or scheduling.
	read, err := p.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(ctx, read)
	root, err := restore(ctx, read, s, storeFor(t))
	if err != nil || root.Version() != 3 || len(root.PendingEvents()) != 0 {
		t.Fatal("restart", err)
	}
	if v, _ := root.State(); v != three.State {
		t.Fatal("restored state")
	}
	if err := read.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	unchanged(t, ctx, p, s, beforeReplay)
	projector := es.Projector{Name: "reservation-read", Generation: 1, AggregateType: s.Key.AggregateType, Store: store,
		Apply: func(_ context.Context, _ pgx.Tx, k es.AggregateKey, page []es.EventEnvelope) error {
			for _, e := range page {
				v, err := codec.DecodeEnvelope(e)
				if err != nil || v.After.Scope != s || k != s.Key {
					return inconsistent
				}
			}
			return nil
		}}
	if n, err := projector.ProjectStreamPage(ctx, p, s.Key, 8); err != nil || n != 3 {
		t.Fatal("projection", n, err)
	}
	expect(t, ctx, p, totals{1, 3, 3, 3, 4, 2})
	status(t, ctx, p, one.State.Ref, "superseded")
	status(t, ctx, p, two.State.Ref, "completed")
	var valid int
	err = p.QueryRow(ctx, `SELECT count(*) FROM es_integration_events i JOIN es_stored_events e ON e.event_id=i.source_event_id
WHERE e.org_id=$1 AND e.aggregate_type=$2 AND e.aggregate_id=$3 AND i.producer_context=$4 AND i.integration_ordinal=0
AND i.event_type='ReservationStateChanged' AND i.event_schema_version=1
AND convert_from(i.payload,'UTF8')::jsonb->>'Phase'=e.payload->'After'->>'Phase'`,
		s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID, s.Context).Scan(&valid)
	if err != nil || valid != 3 {
		t.Fatal("original mapped intents", valid, err)
	}
	unchanged(t, ctx, p, s, beforeReplay)
	headIs(t, ctx, p, s, 3)
	t.Log("PM01B_P2_C_REPLAY_EXACT_ROWS PASS")
	t.Log("PM01B_ATOMIC_LIFECYCLE_REPLAY PASS")
}

func TestPM01BScopeAndConfirm(t *testing.T) {
	p, other := pgtest.Open(t), pgtest.Open(t)
	ctx := testContext(t)
	store, s := storeFor(t), testScope()
	otherOrg, otherType, otherContext := s, s, s
	otherOrg.Key.OrganizationID = "second"
	otherType.Key.AggregateType = "process.reservation-other.v1"
	otherContext.Context = "other-schema"
	initial := cmd("same", start, 0, es.TimerRef{}, future)
	first := run(t, ctx, p, store, s, initial, nil)
	org := run(t, ctx, p, store, otherOrg, initial, nil)
	typ := run(t, ctx, p, store, otherType, initial, nil)
	foreign := run(t, ctx, other, store, otherContext, initial, nil)
	if first.State.Ref.Key == org.State.Ref.Key || first.State.Ref.Key == typ.State.Ref.Key || first.State.Ref.Key == foreign.State.Ref.Key {
		t.Fatal("timer alias")
	}
	if _, err := execute(ctx, p, store, s, cmd("foreign", confirm, 1, typ.State.Ref, ""), allowed(s), nil); err == nil {
		t.Fatal("foreign timer accepted")
	}
	if _, err := execute(ctx, p, store, otherContext, cmd("alias", observe, 1, es.TimerRef{}, ""), allowed(otherContext), nil); err == nil {
		t.Fatal("same schema context alias")
	}
	if _, err := execute(ctx, p, store, s, initial, allowed(otherOrg), nil); err == nil {
		t.Fatal("unauthorized duplicate")
	}
	end := run(t, ctx, p, store, s, cmd("confirm", confirm, 1, first.State.Ref, ""), nil)
	if end.State.Phase != confirmed || end.Version != 2 {
		t.Fatal("confirm")
	}
	status(t, ctx, p, first.State.Ref, "cancelled")
	status(t, ctx, p, org.State.Ref, "pending")
	status(t, ctx, p, typ.State.Ref, "pending")
	status(t, ctx, other, foreign.State.Ref, "pending")
	expect(t, ctx, p, totals{3, 4, 4, 4, 4, 3})
	expect(t, ctx, other, totals{1, 1, 1, 1, 1, 1})
	t.Log("PM01B_SCOPE_TIMER_OWNERSHIP_CONFIRM PASS")
}

func TestPM01BPostAppendRollback(t *testing.T) {
	p := pgtest.Open(t)
	ctx := testContext(t)
	store, s := storeFor(t), testScope()
	first := run(t, ctx, p, store, s, cmd("first", start, 0, es.TimerRef{}, future), nil)
	// Deliberately inconsistent fixture data, not a supported process writer:
	// cancellation without the corresponding process transition.
	_, err := p.Exec(ctx, "UPDATE es_timers SET status='cancelled'")
	if err != nil {
		t.Fatal(err)
	}
	beforeRollback := inventory(t, ctx, p, s)
	headIs(t, ctx, p, s, 1)
	tx := begin(t, ctx, p)
	if _, err := stage(ctx, tx, store, s, cmd("confirm", confirm, 1, first.State.Ref, ""), allowed(s), nil); !errors.Is(err, es.ErrTimerConflict) {
		t.Fatal("post-append timer conflict", err)
	}
	var healthy int
	if err := tx.QueryRow(ctx, "SELECT 1").Scan(&healthy); err != nil || healthy != 1 {
		t.Fatal("expected healthy transaction", err)
	}
	expect(t, ctx, tx, totals{1, 2, 2, 2, 1, 1})
	headIs(t, ctx, tx, s, 2)
	expect(t, ctx, p, totals{1, 1, 1, 1, 1, 1})
	unchanged(t, ctx, p, s, beforeRollback)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	expect(t, ctx, p, totals{1, 1, 1, 1, 1, 1})
	status(t, ctx, p, first.State.Ref, "cancelled")
	headIs(t, ctx, p, s, 1)
	unchanged(t, ctx, p, s, beforeRollback)
	t.Log("PM01B_P2_C_POST_APPEND_EXACT_ROLLBACK PASS")
	t.Log("PM01B_POST_APPEND_HEALTHY_ROLLBACK PASS")
}

func TestPM01BMissing0009(t *testing.T) {
	p := pgtest.Open(t)
	ctx := testContext(t)
	store, s := storeFor(t), testScope()
	// Transactional test-only removal in the disposable fixture. Rollback
	// restores the exact existing migration and no other session sees DDL.
	tx := begin(t, ctx, p)
	if _, err := tx.Exec(ctx, "DROP TABLE es_timers RESTRICT"); err != nil {
		t.Fatal(err)
	}
	_, err := stage(ctx, tx, store, s, cmd("first", start, 0, es.TimerRef{}, future), allowed(s), nil)
	var pgErr interface{ SQLState() string }
	if !errors.As(err, &pgErr) || pgErr.SQLState() != "42P01" {
		t.Fatal("missing 0009", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	expect(t, ctx, p, totals{})
	t.Log("PM01B_MISSING_0009_START_ROLLBACK PASS")
}

func TestPM01BFinalFenceRollback(t *testing.T) {
	p := pgtest.Open(t)
	ctx := testContext(t)
	store, s := storeFor(t), testScope()
	first := run(t, ctx, p, store, s, cmd("first", start, 0, es.TimerRef{}, past), nil)
	cl := claimDue(t, ctx, p, worker(s, time.Second))
	c := cmd(cl.CommandID(), expire, 1, cl.Ref(), past)
	beforeRollback := inventory(t, ctx, p, s)
	headIs(t, ctx, p, s, 1)
	tx := begin(t, ctx, p)
	pending := prepare(t, ctx, tx, store, s, c, cl)
	if pending.root.Version() != 1 || pending.result.Version != 2 {
		t.Fatal("not tentative")
	}
	expect(t, ctx, tx, totals{1, 2, 2, 2, 2, 1})
	headIs(t, ctx, tx, s, 2)
	expect(t, ctx, p, totals{1, 1, 1, 1, 1, 1})
	unchanged(t, ctx, p, s, beforeRollback)
	// Hold the valid process/stream/timer lock order, wait across the actual
	// persisted DB-clock lease expiry; never mutate the lease or bypass fence.
	_, err := tx.Exec(ctx, `SELECT pg_sleep((GREATEST(0,EXTRACT(EPOCH FROM (lease_until-clock_timestamp())))+0.02)::double precision)
FROM es_timers WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4`,
		cl.Ref().Key.ProducerContext, cl.Ref().Key.OrganizationID, cl.Ref().Key.TimerID, cl.Ref().Generation)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := finish(ctx, tx, pending); !errors.Is(err, es.ErrTimerLeaseLost) {
		t.Fatal("final fence not rejected", err)
	}
	var healthy int
	if err := tx.QueryRow(ctx, "SELECT 1").Scan(&healthy); err != nil || healthy != 1 {
		t.Fatal("stale fence must leave SQL healthy", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	expect(t, ctx, p, totals{1, 1, 1, 1, 1, 1})
	status(t, ctx, p, first.State.Ref, "inflight")
	headIs(t, ctx, p, s, 1)
	unchanged(t, ctx, p, s, beforeRollback)
	if pending.root.Version() != 1 || len(pending.root.PendingEvents()) != 1 {
		t.Fatal("lost fence acknowledged tentative root")
	}
	t.Log("PM01B_P2_C_FINAL_FENCE_EXACT_ROLLBACK PASS")
	fresh := claimDue(t, ctx, p, worker(s, time.Minute))
	if fresh.Ref() != cl.Ref() || fresh.CommandID() != c.ID || fresh.Attempt() != 2 {
		t.Fatal("same generation reclaim")
	}
	end := run(t, ctx, p, store, s, c, fresh)
	if end.State.Phase != expired {
		t.Fatal("reclaimed completion")
	}
	expect(t, ctx, p, totals{1, 2, 2, 2, 2, 1})
	t.Log("PM01B_FINAL_FENCE_HEALTHY_ROLLBACK PASS")
}
