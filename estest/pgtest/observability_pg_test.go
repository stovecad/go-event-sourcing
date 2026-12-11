package pgtest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
	ob "github.com/stovecad/go-event-sourcing/observe"
)

// A bounded caller-owned sink. Every emission verifies the application has
// left its protected transaction/lease path; no callbacks during Capture.
type obsHarness struct {
	t         *testing.T
	rec       ob.Recorder
	protected bool
	calls     int
}

func newObsHarness(t *testing.T) *obsHarness {
	h := &obsHarness{t: t}
	h.rec = ob.NewRecorder(func(o ob.Observation) {
		if h.protected {
			t.Error("sink inside transaction or lease-sensitive path")
		}
		op, out, _, _ := o.Values()
		if op.String() == "" || out.String() == "" {
			t.Error("invalid emission")
		}
		if strings.Contains(fmt.Sprint(o), "private-secret") {
			t.Error("private input leaked")
		}
		h.calls++
	})
	return h
}

func (h *obsHarness) emit(v ob.Observation, op ob.Operation, out ob.Outcome, d ob.Deltas) {
	h.t.Helper()
	a, b, elapsed, got := v.Values()
	if a != op || b != out || elapsed < 0 || got != d {
		h.t.Fatalf("observation %s/%s %+v, want %s/%s %+v", a, b, got, op, out, d)
	}
	before := h.calls
	h.rec.Emit(v)
	if h.calls != before+1 {
		h.t.Fatal("missing or repeated observation")
	}
}

func obsBegin(t testing.TB, c context.Context, p *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := p.BeginTx(c, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

func obsRoot(t testing.TB, s es.Store) *es.AggregateRoot[[]string] {
	t.Helper()
	root, err := es.NewAggregateRoot(key, []string{}, func(v []string) ([]string, error) { return append([]string(nil), v...), nil }, s.Registry)
	if err != nil {
		t.Fatal(err)
	}
	reducer, err := es.TypedAggregateReducer(codec, func(v *[]string, e label) error { *v = append(*v, e.Name); return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(es.AggregatePartial[[]string]{Name: "labels", Handlers: map[es.EventSignature]es.AggregateReducer[[]string]{codec.Signature(): reducer}}); err != nil {
		t.Fatal(err)
	}
	return root
}

func obsBudget(n int) es.AggregateReplayBudget {
	return es.AggregateReplayBudget{MaxEvents: n, MaxEventBytes: 1024, MaxPageBytes: 4096, PageTimeout: 5 * time.Second}
}

func obsInventory(t *testing.T, c context.Context, p *pgxpool.Pool) string {
	t.Helper()
	var s strings.Builder
	for _, table := range []string{"es_stream_heads", "es_stored_events", "es_outbox", "es_receipts", "es_integration_events", "es_inbox_receipts"} {
		var v string
		if err := p.QueryRow(c, "SELECT COALESCE(jsonb_agg(to_jsonb(x) ORDER BY to_jsonb(x)::text),'[]'::jsonb)::text FROM "+table+" x").Scan(&v); err != nil {
			t.Fatal(err)
		}
		s.WriteString(v)
	}
	return s.String()
}

func TestObservabilityPGTransactions(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	h := newObsHarness(t)
	d := ob.Deltas{EventsStaged: 1}
	// Exact inventories before/after a real rollback including a released
	// savepoint, followed by physical commit and synthetic lost ACK.
	for i, finish := range []ob.Outcome{ob.OutcomeRolledBack, ob.OutcomeCommitted, ob.OutcomeUnknown} {
		before := obsInventory(t, c, p)
		tx := obsBegin(t, c, p)
		defer tx.Rollback(c)
		h.protected = true
		sub, err := tx.Begin(c)
		if err != nil {
			t.Fatal(err)
		}
		expected := int64(0)
		if i == 2 {
			expected = 1
		}
		id := fmt.Sprintf("private-secret-%d", i)
		start := h.rec.Start()
		stored, err := s.AppendWithinTx(c, sub, key, es.ExpectedVersion(expected), bc02Meta(id), bc02Events(t, "private-secret-payload"))
		if err != nil || len(stored) != 1 {
			t.Fatal("append", err)
		}
		appendSample := h.rec.Capture(start, ob.OpAppend, ob.OutcomeStaged, ob.Deltas{EventsStaged: int64(len(stored))})
		start = h.rec.Start()
		if err := bc02Receipt(c, sub, s, id, expected); err != nil {
			t.Fatal(err)
		}
		receiptSample := h.rec.Capture(start, ob.OpReceiptInsert, ob.OutcomeStaged, ob.Deltas{})
		if err := sub.Commit(c); err != nil {
			t.Fatal("savepoint release", err)
		}
		if got := obsInventory(t, c, p); got != before {
			t.Fatal("savepoint is not outer commit")
		}
		// Do not report the savepoint as TxFinish.
		start = h.rec.Start()
		if finish == ob.OutcomeRolledBack {
			err = tx.Rollback(c)
		} else {
			err = tx.Commit(c)
		}
		if err != nil {
			t.Fatal("physical finish", err)
		}
		if finish == ob.OutcomeUnknown {
			err = errors.New("synthetic lost commit acknowledgement")
		}
		// Fixture simulates the caller seeing the synthetic error after physical
		// commit; discard the handle and never use the actual fixture knowledge
		// to claim an acknowledged commit in its observation.
		if finish == ob.OutcomeUnknown && err == nil {
			t.Fatal("missing synthetic ACK loss")
		}
		finishSample := h.rec.Capture(start, ob.OpTxFinish, finish, ob.Deltas{})
		h.protected = false
		h.emit(appendSample, ob.OpAppend, ob.OutcomeStaged, d)
		h.emit(receiptSample, ob.OpReceiptInsert, ob.OutcomeStaged, ob.Deltas{})
		h.emit(finishSample, ob.OpTxFinish, finish, ob.Deltas{})
		after := obsInventory(t, c, p)
		if (after == before) != (finish == ob.OutcomeRolledBack) {
			t.Fatal("transaction inventory")
		}
		if finish == ob.OutcomeUnknown {
			// Fresh authorized read of the original receipt identity; not a
			// second TxFinish or durable event count. Fixed test authority.
			read := obsBegin(t, c, p)
			defer read.Rollback(c)
			h.protected = true
			start = h.rec.Start()
			var actor, digest string
			var original int64
			err := read.QueryRow(c, "SELECT actor_id,digest,original_expected_version FROM es_receipts WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND command_id=$4", key.OrganizationID, key.AggregateType, key.AggregateID, id).Scan(&actor, &digest, &original)
			if err != nil || actor != "actor" || digest != id || original != expected {
				t.Fatal("authoritative reconciliation", err)
			}
			sample := h.rec.Capture(start, ob.OpTxReconcile, ob.OutcomeFound, ob.Deltas{})
			if err := read.Rollback(c); err != nil {
				t.Fatal(err)
			}
			h.protected = false
			h.emit(sample, ob.OpTxReconcile, ob.OutcomeFound, ob.Deltas{})
		}
	}
	// Disabled recorder neither changes original error nor invokes the sink.
	var disabled ob.Recorder
	tx := obsBegin(t, c, p)
	defer tx.Rollback(c)
	start := disabled.Start()
	_, err := s.AppendWithinTx(c, tx, key, 0, bc02Meta("private-secret-conflict"), bc02Events(t, "red"))
	if !errors.Is(err, es.ErrVersionConflict) {
		t.Fatal("CAS error identity", err)
	}
	sample := disabled.Capture(start, ob.OpAppend, ob.OutcomeConflict, ob.Deltas{})
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	disabled.Emit(sample)
	if sample != (ob.Observation{}) {
		t.Fatal("disabled captured")
	}
	reader := readConn(t, c, p)
	bc02CheckCounts(t, c, reader, 2, 2, 0)
	t.Log("ES_OBS_01_PG_TX_BOUNDARIES PASS (physical commit + synthetic lost ACK; actual wire loss NOT_RUN)")
}

func TestObservabilityPGInboxIntegration(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	h := newObsHarness(t)
	before := obsInventory(t, c, p)
	tx := obsBegin(t, c, p)
	defer tx.Rollback(c)
	h.protected = true
	start := h.rec.Start()
	sentinel := errors.New("private-secret-mapper")
	_, _, err := s.AppendWithIntegrationWithinTx(c, tx, key, 0, bc02Meta("private-secret-map"), bc02Events(t, "red"), es.IntegrationMapping{ProducerContext: "fixture", Map: func(es.EventEnvelope) ([]es.IntegrationEvent, error) { return nil, sentinel }})
	if err == nil {
		t.Fatal("mapper failure missing")
	}
	sample := h.rec.Capture(start, ob.OpIntegrationAppend, ob.OutcomeError, ob.Deltas{})
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	h.protected = false
	h.emit(sample, ob.OpIntegrationAppend, ob.OutcomeError, ob.Deltas{})
	if obsInventory(t, c, p) != before {
		t.Fatal("mapper failure rollback changed inventory")
	}
	tx = obsBegin(t, c, p)
	defer tx.Rollback(c)
	h.protected = true
	start = h.rec.Start()
	calls := 0
	stored, intents, err := s.AppendWithIntegrationWithinTx(c, tx, key, 0, bc02Meta("private-secret-outer"), bc02Events(t, "one"), bc02Map("fixture", &calls))
	if err != nil || calls != 1 || len(stored) != 1 || len(intents) != 1 {
		t.Fatal("integration append", err)
	}
	d := ob.Deltas{EventsStaged: int64(len(stored)), IntegrationIntentsStaged: int64(len(intents))}
	integration := h.rec.Capture(start, ob.OpIntegrationAppend, ob.OutcomeStaged, d)
	if err := bc02Receipt(c, tx, s, "private-secret-outer", 0); err != nil {
		t.Fatal(err)
	}
	start = h.rec.Start()
	cl, receipt, err := s.ClaimInboxWithinTx(c, tx, inboxKey, inboxFP)
	if err != nil || cl == nil || receipt != nil {
		t.Fatal("claim", err)
	}
	claim := h.rec.Capture(start, ob.OpInboxClaim, ob.OutcomeStaged, ob.Deltas{})
	start = h.rec.Start()
	if err := cl.CompleteWithinTx(c, json.RawMessage(`{"private":"private-secret"}`)); err != nil {
		t.Fatal(err)
	}
	completed := h.rec.Capture(start, ob.OpInboxComplete, ob.OutcomeStaged, ob.Deltas{})
	if err := tx.Commit(c); err != nil {
		t.Fatal(err)
	}
	h.protected = false
	h.emit(integration, ob.OpIntegrationAppend, ob.OutcomeStaged, d)
	h.emit(claim, ob.OpInboxClaim, ob.OutcomeStaged, ob.Deltas{})
	h.emit(completed, ob.OpInboxComplete, ob.OutcomeStaged, ob.Deltas{})
	before = obsInventory(t, c, p)
	for _, conflict := range []bool{false, true} {
		tx = obsBegin(t, c, p)
		defer tx.Rollback(c)
		h.protected = true
		fp := inboxFP
		if conflict {
			fp.Digest[0] ^= 1
		}
		start = h.rec.Start()
		cl, receipt, err := s.ClaimInboxWithinTx(c, tx, inboxKey, fp)
		out := ob.OutcomeDuplicate
		if conflict {
			if !errors.Is(err, es.ErrInboxConflict) || cl != nil || receipt != nil {
				t.Fatal("inbox conflict", err)
			}
			out = ob.OutcomeConflict
		} else if err != nil || cl != nil || receipt == nil {
			t.Fatal("duplicate", err)
		}
		sample = h.rec.Capture(start, ob.OpInboxClaim, out, ob.Deltas{})
		if err := tx.Rollback(c); err != nil {
			t.Fatal(err)
		}
		h.protected = false
		h.emit(sample, ob.OpInboxClaim, out, ob.Deltas{})
	}
	if obsInventory(t, c, p) != before {
		t.Fatal("duplicate/conflict changed inventory")
	}
	t.Log("ES_OBS_01_PG_INBOX_INTEGRATION PASS")
}

func TestObservabilityPGReplayProjection(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	h := newObsHarness(t)
	commit(t, c, p, s, key, 0, "replay", "red", "blue")
	root := obsRoot(t, s)
	for _, out := range []ob.Outcome{ob.OutcomeMore, ob.OutcomeComplete, ob.OutcomeComplete} {
		tx := obsBegin(t, c, p)
		defer tx.Rollback(c)
		h.protected = true
		start := h.rec.Start()
		page, err := es.ReplayAggregatePageBudgetedWithinTx(c, tx, s, root, obsBudget(1), nil)
		if err != nil || page.Complete != (out == ob.OutcomeComplete) {
			t.Fatal("replay", err)
		}
		d := ob.Deltas{ReplayEvents: int64(page.Applied), ReplayPayloadBytes: page.PayloadBytes}
		sample := h.rec.Capture(start, ob.OpReplayPage, out, d)
		if err := tx.Rollback(c); err != nil {
			t.Fatal(err)
		}
		h.protected = false
		h.emit(sample, ob.OpReplayPage, out, d)
	}
	if root.Version() != 2 {
		t.Fatal("replay root")
	}
	tx := obsBegin(t, c, p)
	defer tx.Rollback(c)
	h.protected = true
	start := h.rec.Start()
	cancelled, cancel := context.WithCancel(c)
	cancel()
	page, err := es.ReplayAggregatePageBudgetedWithinTx(cancelled, tx, s, obsRoot(t, s), obsBudget(1), nil)
	if err == nil || page.Applied != 0 {
		t.Fatal("cancellation")
	}
	sample := h.rec.Capture(start, ob.OpReplayPage, ob.OutcomeError, ob.Deltas{})
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	h.protected = false
	h.emit(sample, ob.OpReplayPage, ob.OutcomeError, ob.Deltas{})
	// No saved snapshot: restore uses canonical history. Later save and use a
	// valid snapshot, without counting nested replay a second time.
	sc := es.SnapshotCodec[[]string]{SchemaVersion: 1, Encode: func(s []string) (json.RawMessage, error) { return json.Marshal(s) }, Decode: func(b json.RawMessage) ([]string, error) { var s []string; err := json.Unmarshal(b, &s); return s, err }}
	for _, used := range []bool{false, true} {
		tx = obsBegin(t, c, p)
		defer tx.Rollback(c)
		h.protected = true
		start = h.rec.Start()
		restored := obsRoot(t, s)
		report, err := es.RestoreAggregateBudgetedWithinTx(c, tx, s, restored, sc, obsBudget(8), nil)
		if err != nil || report.UsedSnapshot != used || restored.Version() != 2 {
			t.Fatal("restore", err)
		}
		out := ob.OutcomeSnapshotFallback
		if used {
			out = ob.OutcomeSnapshotUsed
		}
		d := ob.Deltas{ReplayEvents: int64(report.ReplayedEvents), SnapshotRejected: int64(report.RejectedSnapshots)}
		sample = h.rec.Capture(start, ob.OpSnapshotRestore, out, d)
		if !used {
			if err := es.SaveAggregateSnapshotWithinTx(c, tx, restored, sc); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(c); err != nil {
			t.Fatal(err)
		}
		h.protected = false
		h.emit(sample, ob.OpSnapshotRestore, out, d)
	}
	// A second stream fails after first page commit. The sweep observation
	// retains that known prefix, never claims the failed stream committed.
	second := key
	second.AggregateID = "two"
	commit(t, c, p, s, second, 0, "projection-second", "green")
	problem := errors.New("private-secret-projection")
	pr := es.Projector{Name: "observe-view", Generation: 1, AggregateType: key.AggregateType, Store: s, Apply: func(_ context.Context, _ pgx.Tx, k es.AggregateKey, _ []es.EventEnvelope) error {
		if !h.protected {
			t.Error("expected caller operation scope")
		}
		if k == second {
			return problem
		}
		return nil
	}}
	scope := es.ProjectionScope{OrganizationID: key.OrganizationID, AggregateType: key.AggregateType, Projector: pr.Name}
	h.protected = true
	start = h.rec.Start()
	progress, err := pr.SweepPendingPage(c, p, scope, "", 2, 2)
	if err == nil || progress.AppliedEvents != 2 || progress.ScannedStreams != 1 {
		t.Fatalf("projection prefix %+v %v", progress, err)
	}
	d := ob.Deltas{ProjectionEvents: int64(progress.AppliedEvents)}
	sample = h.rec.Capture(start, ob.OpProjectionSweep, ob.OutcomeError, d)
	h.protected = false
	h.emit(sample, ob.OpProjectionSweep, ob.OutcomeError, d)
	var n int
	if err := p.QueryRow(c, "SELECT count(*) FROM es_checkpoints WHERE projector=$1", pr.Name).Scan(&n); err != nil || n != 1 {
		t.Fatal("checkpoint prefix", n, err)
	}
	t.Log("ES_OBS_01_PG_REPLAY_PROJECTION_PREFIX PASS")
}

func TestObservabilityPGReactorTimer(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	h := newObsHarness(t)
	pmAuthority(t, c, p)
	commit(t, c, p, s, key, 0, "reactor-event", "red")
	// Each named reactor has its own delivery ledger over the same source.
	for _, out := range []ob.Outcome{ob.OutcomeAcknowledged, ob.OutcomeRetryScheduled, ob.OutcomeDeadLettered, ob.OutcomeLeaseLost, ob.OutcomeQuarantined} {
		r := es.Reactor{Name: "observe-" + out.String(), OrganizationID: key.OrganizationID, EventTypes: []string{codec.Type}, Store: s, MaxAttempts: 2, LeaseDuration: time.Minute, RetryBase: time.Minute, RetryMax: time.Minute}
		if out == ob.OutcomeDeadLettered {
			r.MaxAttempts = 1
		}
		calls := 0
		r.Handle = func(_ context.Context, e es.EventEnvelope) error {
			calls++
			if !h.protected {
				t.Error("handler outside protected scope")
			}
			switch out {
			case ob.OutcomeRetryScheduled, ob.OutcomeDeadLettered:
				return errors.New("private-secret-handler")
			case ob.OutcomeLeaseLost:
				_, err := p.Exec(c, "UPDATE es_reactor_deliveries SET lease_until=clock_timestamp()-interval '1 second' WHERE reactor=$1 AND event_id=$2", r.Name, e.EventID)
				return err
			}
			return nil
		}
		if out == ob.OutcomeQuarantined {
			second := codec
			second.SchemaVersion = 2
			if err := second.Register(s.Registry); err != nil {
				t.Fatal(err)
			}
			u := es.NewUpcasters(s.Registry)
			if err := u.SetCurrent(codec.Type, 2); err != nil {
				t.Fatal(err)
			}
			r.Upcasters = u
			r.QuarantineOnSchemaError = true
		}
		h.protected = true
		start := h.rec.Start()
		report, err := r.TickOnce(c, p)
		got := ob.OutcomeError
		if err != nil {
			if errors.Is(err, es.ErrReactorLeaseLost) {
				got = ob.OutcomeLeaseLost
			}
		} else {
			switch {
			case report.Delivered:
				got = ob.OutcomeAcknowledged
			case report.RetryScheduled:
				got = ob.OutcomeRetryScheduled
			case report.DeadLettered:
				got = ob.OutcomeDeadLettered
			case report.SchemaQuarantined:
				got = ob.OutcomeQuarantined
			case !report.Claimed:
				got = ob.OutcomeNoDue
			}
		}
		if got != out || (out == ob.OutcomeQuarantined && calls != 0) || (out != ob.OutcomeQuarantined && calls != 1) {
			t.Fatalf("reactor outcome %s want %s report %+v err %v", got, out, report, err)
		}
		d := ob.Deltas{ReactorSeedScanned: int64(report.Seed.Scanned), ReactorSeedInserted: int64(report.Seed.Inserted)}
		if report.Claimed {
			d.ReactorClaims = 1
		}
		if d.ReactorSeedInserted != 1 || (out == ob.OutcomeLeaseLost && d.ReactorClaims != 1) {
			t.Fatal("missing committed seed/claim prefix")
		}
		sample := h.rec.Capture(start, ob.OpReactorTick, got, d)
		h.protected = false
		h.emit(sample, ob.OpReactorTick, out, d)
		if out == ob.OutcomeRetryScheduled {
			// Retire the pending retry under a lower limit without taking a lease.
			r.MaxAttempts = 1
			if _, err := p.Exec(c, `UPDATE es_reactor_deliveries SET next_attempt_at=clock_timestamp()
 WHERE reactor=$1 AND event_id=$2 AND status='pending'`, r.Name, report.EventID); err != nil {
				t.Fatal(err)
			}
			h.protected = true
			start := h.rec.Start()
			exhausted, err := r.TickOnce(c, p)
			if err != nil || !exhausted.DeadLettered || exhausted.Claimed || exhausted.EventID != report.EventID ||
				exhausted.Attempt != report.Attempt || calls != 1 {
				t.Fatalf("exhausted retry report %+v after %+v, handler calls %d, error %v", exhausted, report, calls, err)
			}
			d := ob.Deltas{ReactorSeedScanned: int64(exhausted.Seed.Scanned), ReactorSeedInserted: int64(exhausted.Seed.Inserted)}
			sample := h.rec.Capture(start, ob.OpReactorTick, ob.OutcomeDeadLettered, d)
			h.protected = false
			h.emit(sample, ob.OpReactorTick, ob.OutcomeDeadLettered, d)
		}
		if out == ob.OutcomeAcknowledged {
			h.protected = true
			start = h.rec.Start()
			idle, err := r.TickOnce(c, p)
			if err != nil || idle.Claimed {
				t.Fatal("idle", err)
			}
			d := ob.Deltas{ReactorSeedScanned: int64(idle.Seed.Scanned), ReactorSeedInserted: int64(idle.Seed.Inserted)}
			sample := h.rec.Capture(start, ob.OpReactorTick, ob.OutcomeNoDue, d)
			h.protected = false
			h.emit(sample, ob.OpReactorTick, ob.OutcomeNoDue, d)
		}
	}
	// Timer samples are held in fixed local slots from claim through physical
	// completion or acknowledged failure; never call the sink on active lease.
	for _, dead := range []bool{false, true} {
		id := "complete"
		if dead {
			id = "dead"
		}
		pmSchedule(t, c, p, pmKey(id), pmCommand(pmPast, 1))
		w := pmWorker()
		h.protected = true
		start := h.rec.Start()
		cl, err := w.ClaimDue(c, p)
		if err != nil || cl == nil {
			t.Fatal("timer claim", err)
		}
		claim := h.rec.Capture(start, ob.OpTimerClaim, ob.OutcomeClaimed, ob.Deltas{})
		start = h.rec.Start()
		if err := cl.Renew(c); err != nil {
			t.Fatal(err)
		}
		renew := h.rec.Capture(start, ob.OpTimerRenew, ob.OutcomeCommitted, ob.Deltas{})
		start = h.rec.Start()
		var terminal ob.Observation
		op, out := ob.OpTimerComplete, ob.OutcomeStaged
		if dead {
			isDead, err := cl.Fail(c)
			if err != nil || !isDead {
				t.Fatal("timer fail", err)
			}
			op, out = ob.OpTimerFail, ob.OutcomeDeadLettered
			terminal = h.rec.Capture(start, op, out, ob.Deltas{})
		} else {
			tx := obsBegin(t, c, p)
			defer tx.Rollback(c)
			// Real fenced command receipt and completion, same outer transaction.
			pmWrite(t, c, tx, s, cl, 1)
			start = h.rec.Start()
			if err := cl.CompleteWithinTx(c, tx); err != nil {
				t.Fatal(err)
			}
			terminal = h.rec.Capture(start, op, out, ob.Deltas{})
			if err := tx.Commit(c); err != nil {
				t.Fatal(err)
			}
		}
		h.protected = false
		h.emit(claim, ob.OpTimerClaim, ob.OutcomeClaimed, ob.Deltas{})
		h.emit(renew, ob.OpTimerRenew, ob.OutcomeCommitted, ob.Deltas{})
		h.emit(terminal, op, out, ob.Deltas{})
		// Terminal claim cannot renew or fail again. False+error is not retry.
		start = h.rec.Start()
		flag, err := cl.Fail(c)
		if flag || !errors.Is(err, es.ErrTimerLeaseLost) {
			t.Fatal("stale timer fail", err)
		}
		h.emit(h.rec.Capture(start, ob.OpTimerFail, ob.OutcomeLeaseLost, ob.Deltas{}), ob.OpTimerFail, ob.OutcomeLeaseLost, ob.Deltas{})
	}
	t.Log("ES_OBS_01_PG_REACTOR_TIMER PASS")
}

// Benchmark modes do identical business work. The enabled sink is bounded
// (two integer accumulators), no exporter/network. No growth of committed
// append history; replay uses a fixed stream and a fresh root; Tick is no_due.
func obsBenchRecorder(mode string) (ob.Recorder, *int64) {
	count := new(int64)
	if mode != "Enabled" {
		return ob.Recorder{}, count
	}
	return ob.NewRecorder(func(o ob.Observation) {
		op, _, _, _ := o.Values()
		if op != 0 {
			*count++
		}
	}), count
}

func BenchmarkObservabilityAppend(b *testing.B) {
	for _, mode := range []string{"Baseline", "Disabled", "Enabled"} {
		b.Run(mode, func(b *testing.B) {
			p := pgtest.Open(b)
			c := contextFor(b)
			s := storeFor(b)
			event, err := codec.Encode(label{Name: "fixed"})
			if err != nil {
				b.Fatal(err)
			}
			events := []es.Event{event}
			meta := bc02Meta("bench-append")
			rec, count := obsBenchRecorder(mode)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx := obsBegin(b, c, p)
				var stamp ob.Stamp
				if mode != "Baseline" {
					stamp = rec.Start()
				}
				stored, err := s.AppendWithinTx(c, tx, key, 0, meta, events)
				var sample ob.Observation
				if mode != "Baseline" {
					sample = rec.Capture(stamp, ob.OpAppend, ob.OutcomeStaged, ob.Deltas{EventsStaged: int64(len(stored))})
				}
				rollbackErr := tx.Rollback(c)
				if err != nil || rollbackErr != nil || len(stored) != 1 {
					b.Fatal("append", err, rollbackErr)
				}
				if mode != "Baseline" {
					rec.Emit(sample)
				}
			}
			b.StopTimer()
			if mode == "Enabled" && *count != int64(b.N) {
				b.Fatal("append count", *count, b.N)
			}
		})
	}
}

func BenchmarkObservabilityReplay(b *testing.B) {
	for _, mode := range []string{"Baseline", "Disabled", "Enabled"} {
		b.Run(mode, func(b *testing.B) {
			p := pgtest.Open(b)
			c := contextFor(b)
			s := storeFor(b)
			commit(b, c, p, s, key, 0, "bench-history", "red", "blue", "green", "yellow")
			budget := obsBudget(4)
			rec, count := obsBenchRecorder(mode)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				root := obsRoot(b, s)
				tx := obsBegin(b, c, p)
				var stamp ob.Stamp
				if mode != "Baseline" {
					stamp = rec.Start()
				}
				page, err := es.ReplayAggregatePageBudgetedWithinTx(c, tx, s, root, budget, nil)
				var sample ob.Observation
				if mode != "Baseline" {
					sample = rec.Capture(stamp, ob.OpReplayPage, ob.OutcomeComplete, ob.Deltas{ReplayEvents: int64(page.Applied), ReplayPayloadBytes: page.PayloadBytes})
				}
				rollbackErr := tx.Rollback(c)
				if err != nil || rollbackErr != nil || page.Applied != 4 || !page.Complete {
					b.Fatal("replay", err, rollbackErr)
				}
				if mode != "Baseline" {
					rec.Emit(sample)
				}
			}
			b.StopTimer()
			if mode == "Enabled" && *count != int64(b.N) {
				b.Fatal("replay count", *count, b.N)
			}
		})
	}
}

func BenchmarkObservabilityReactorNoDue(b *testing.B) {
	for _, mode := range []string{"Baseline", "Disabled", "Enabled"} {
		b.Run(mode, func(b *testing.B) {
			p := pgtest.Open(b)
			c := contextFor(b)
			s := storeFor(b)
			r := es.Reactor{Name: "bench-idle", OrganizationID: key.OrganizationID, EventTypes: []string{codec.Type}, Store: s, DisableHistoricalSeeding: true, Handle: func(context.Context, es.EventEnvelope) error { b.Fatal("unexpected handler"); return nil }}
			rec, count := obsBenchRecorder(mode)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var stamp ob.Stamp
				if mode != "Baseline" {
					stamp = rec.Start()
				}
				report, err := r.TickOnce(c, p)
				if err != nil || report.Claimed || !report.Seed.Disabled {
					b.Fatal("idle", err)
				}
				if mode != "Baseline" {
					rec.Emit(rec.Capture(stamp, ob.OpReactorTick, ob.OutcomeNoDue, ob.Deltas{ReactorSeedScanned: int64(report.Seed.Scanned), ReactorSeedInserted: int64(report.Seed.Inserted)}))
				}
			}
			b.StopTimer()
			if mode == "Enabled" && *count != int64(b.N) {
				b.Fatal("idle count", *count, b.N)
			}
		})
	}
}
