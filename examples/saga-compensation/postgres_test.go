package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

type fixture struct {
	p     *pgxpool.Pool
	ctx   context.Context
	store es.Store
	s     scope
	auth  authorize
}

func newFixture(t *testing.T, id string) fixture {
	t.Helper()
	p := pgtest.Open(t)
	ctx, stop := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(stop)
	var schema string
	if err := p.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	s := testScope(schema, id)
	store, err := newStore()
	if err != nil {
		t.Fatal(err)
	}
	auth := func(ctx context.Context, tx pgx.Tx, actual scope, c command) error {
		if actual != s {
			return es.ErrInvalidEvent
		}
		var physical string
		if err := tx.QueryRow(ctx, "SELECT current_schema()").Scan(&physical); err != nil {
			return err
		}
		if physical != schema {
			return es.ErrInvalidEvent
		}
		if !c.incoming() && !c.firing() && c.Actor != "operator" {
			return es.ErrInvalidEvent
		}
		return nil
	}
	return fixture{p: p, ctx: ctx, store: store, s: s, auth: auth}
}
func (f fixture) begin(t *testing.T) pgx.Tx {
	t.Helper()
	tx, err := f.p.BeginTx(f.ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rollback(f.ctx, tx) })
	return tx
}
func commandFor(id string, version int64, in input) command {
	c := command{ID: id, Actor: "operator", Expected: version, Input: in}
	if c.incoming() {
		c.Expected = -1
		c.Actor = "stock"
		if in.Step == 1 {
			c.Actor = "carrier"
		}
	}
	if c.firing() {
		c.ID = firingID(in.Ref)
		c.Actor = "timer"
		c.Expected = -1
	}
	return c
}
func (f fixture) run(t *testing.T, c command, cl *es.TimerClaim) delivery {
	t.Helper()
	o, err := execute(f.ctx, f.p, f.store, f.s, c, f.auth, cl, false)
	if err != nil {
		t.Fatalf("%s: %v", c.Input.Kind, err)
	}
	return o
}
func (f fixture) prepare(t *testing.T, tx pgx.Tx, c command, cl *es.TimerClaim, recovering bool) staged {
	t.Helper()
	p, err := stage(f.ctx, tx, f.store, f.s, c, f.auth, cl, recovering)
	if err != nil {
		t.Fatalf("stage %s: %v", c.Input.Kind, err)
	}
	return p
}
func (f fixture) finish(t *testing.T, tx pgx.Tx, p staged) outcome {
	t.Helper()
	o, err := finish(f.ctx, tx, p)
	if err != nil {
		t.Fatal("finish", err)
	}
	return o
}
func (f fixture) start(t *testing.T, due string) delivery {
	return f.run(t, commandFor("start", 0, input{Kind: start, Due: due}), nil)
}
func (f fixture) worker(lease time.Duration) es.TimerWorker {
	return es.TimerWorker{ProducerContext: f.s.Context, OrganizationID: f.s.Key.OrganizationID, LeaseDuration: lease, RetryBase: time.Millisecond, RetryMax: time.Millisecond}
}
func (f fixture) claim(t *testing.T, ref es.TimerRef, lease time.Duration) *es.TimerClaim {
	t.Helper()
	ctx, stop := context.WithTimeout(f.ctx, 40*time.Second)
	defer stop()
	w := f.worker(lease)
	for ctx.Err() == nil {
		cl, err := w.ClaimDue(ctx, f.p)
		if err != nil {
			t.Fatal("claim", err)
		}
		if cl != nil {
			if cl.Ref() != ref || cl.CommandID() != firingID(ref) {
				t.Fatal("unexpected timer identity", cl.Ref())
			}
			return cl
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Fatal("timer did not become due", ref)
	return nil
}
func (f fixture) exhaust(t *testing.T, ref es.TimerRef) {
	t.Helper()
	for i := 1; i <= 3; i++ {
		cl := f.claim(t, ref, time.Minute)
		if cl.Attempt() != i {
			t.Fatal("lease attempt", cl.Attempt(), i)
		}
		isDead, err := cl.Fail(f.ctx)
		if err != nil || isDead != (i == 3) {
			t.Fatal("fail/dead", i, isDead, err)
		}
	}
}

type queryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}
type rowsSnapshot map[string][]json.RawMessage

// Full scoped rows (including bytea fingerprints/outcomes and original
// immutable timer payloads), ordered deterministically in one DB snapshot.
// Fixture uses a dedicated tenant/consumer for each tested saga.
func (f fixture) inventory(t *testing.T, q queryer) rowsSnapshot {
	t.Helper()
	var raw []byte
	err := q.QueryRow(f.ctx, `WITH events AS (
 SELECT * FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3
)
SELECT jsonb_build_object(
 'heads',COALESCE((SELECT jsonb_agg(to_jsonb(h) ORDER BY h.head_version) FROM es_stream_heads h WHERE h.org_id=$1 AND h.aggregate_type=$2 AND h.aggregate_id=$3),'[]'::jsonb),
 'events',COALESCE((SELECT jsonb_agg(to_jsonb(e) ORDER BY e.stream_version) FROM events e),'[]'::jsonb),
 'outbox',COALESCE((SELECT jsonb_agg(to_jsonb(o) ORDER BY e.stream_version,o.outbox_id) FROM es_outbox o JOIN events e ON e.event_id=o.event_id),'[]'::jsonb),
 'intents',COALESCE((SELECT jsonb_agg(to_jsonb(i) ORDER BY e.stream_version,i.integration_ordinal) FROM es_integration_events i JOIN events e ON e.event_id=i.source_event_id),'[]'::jsonb),
 'receipts',COALESCE((SELECT jsonb_agg(to_jsonb(r) ORDER BY r.command_id) FROM es_receipts r WHERE r.org_id=$1 AND r.aggregate_type=$2 AND r.aggregate_id=$3),'[]'::jsonb),
 'inbox',COALESCE((SELECT jsonb_agg(to_jsonb(i) ORDER BY i.source,i.message_id) FROM es_inbox_receipts i WHERE i.org_id=$1 AND i.consumer='fulfillment-saga-results-v1'),'[]'::jsonb),
 'timers',COALESCE((SELECT jsonb_agg(to_jsonb(t) ORDER BY t.timer_id,t.generation) FROM es_timers t WHERE t.producer_context=$4 AND t.org_id=$1 AND t.aggregate_type=$2 AND t.aggregate_id=$3),'[]'::jsonb)
)`, f.s.Key.OrganizationID, f.s.Key.AggregateType, f.s.Key.AggregateID, f.s.Context).Scan(&raw)
	if err != nil {
		t.Fatal("inventory", err)
	}
	var v rowsSnapshot
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	if len(v) != 7 {
		t.Fatal("incomplete inventory")
	}
	return v
}
func sameRows(a, b []json.RawMessage) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !bytes.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}
func equalInventory(t *testing.T, a, b rowsSnapshot) {
	t.Helper()
	for _, k := range []string{"heads", "events", "outbox", "intents", "receipts", "inbox", "timers"} {
		if !sameRows(a[k], b[k]) {
			t.Fatalf("durable %s changed", k)
		}
	}
}
func retainedRows(t *testing.T, before, after []json.RawMessage) {
	t.Helper()
	for _, r := range before {
		found := false
		for _, v := range after {
			if bytes.Equal(r, v) {
				found = true
				break
			}
		}
		if !found {
			t.Fatal("immutable durable row removed or modified")
		}
	}
}
func delta(t *testing.T, before, after rowsSnapshot, c command, d delivery) {
	t.Helper()
	n := 0
	if d.Changed {
		n = 1
	}
	m := 0
	if d.Intent != (intent{}) {
		m = 1
	}
	for _, k := range []string{"events", "outbox"} {
		if len(after[k]) != len(before[k])+n {
			t.Fatal("unexpected append count", k)
		}
		retainedRows(t, before[k], after[k])
	}
	if len(after["intents"]) != len(before["intents"])+m {
		t.Fatal("intent count")
	}
	retainedRows(t, before["intents"], after["intents"])
	for _, k := range []string{"receipts", "inbox"} {
		want := len(before[k])
		if (k == "inbox") == c.incoming() {
			want++
		}
		if len(after[k]) != want {
			t.Fatal("receipt count", k)
		}
		retainedRows(t, before[k], after[k])
	}
	if !d.Changed {
		for _, k := range []string{"heads", "events", "outbox", "intents", "timers"} {
			if !sameRows(before[k], after[k]) {
				t.Fatal("semantic no-op changed", k)
			}
		}
	}
	// Compare the new complete receipt against its canonical command and result.
	if c.incoming() {
		var row struct {
			Source, MessageID    string
			FingerprintVersion   int
			Fingerprint, Outcome string
		}
		type inboxRow struct {
			Source      string `json:"source"`
			MessageID   string `json:"message_id"`
			Version     int    `json:"fingerprint_version"`
			Fingerprint string `json:"fingerprint"`
			Outcome     string `json:"outcome"`
		}
		found := false
		for _, raw := range after["inbox"] {
			var x inboxRow
			if json.Unmarshal(raw, &x) != nil {
				t.Fatal("inbox decode")
			}
			if x.Source == c.Actor && x.MessageID == c.ID {
				row.Source, row.MessageID, row.FingerprintVersion, row.Fingerprint, row.Outcome = x.Source, x.MessageID, x.Version, x.Fingerprint, x.Outcome
				found = true
			}
		}
		// Bytea JSON rendering uses hex, including the leading \\x.
		if !found || row.FingerprintVersion != 1 || row.Fingerprint != fmt.Sprintf("\\x%x", c.fingerprint(d.State.Scope).Digest) || row.Outcome != fmt.Sprintf("\\x%x", d.Raw) {
			t.Fatal("original inbox outcome bytes")
		}
	} else {
		type receiptRow struct {
			CommandID string          `json:"command_id"`
			ActorID   string          `json:"actor_id"`
			Expected  int64           `json:"original_expected_version"`
			Digest    string          `json:"digest"`
			Outcome   json.RawMessage `json:"outcome"`
		}
		found := false
		for _, raw := range after["receipts"] {
			var x receiptRow
			if json.Unmarshal(raw, &x) != nil {
				t.Fatal("receipt decode")
			}
			if x.CommandID == c.ID {
				got, err := decodeOutcome(x.Outcome)
				c.Expected = d.Expected
				if err != nil || got != d.outcome || x.Expected != d.Expected || x.ActorID != c.Actor || x.Digest != c.digest(d.State.Scope) {
					t.Fatal("original command receipt evidence", err)
				}
				found = true
			}
		}
		if !found {
			t.Fatal("missing command receipt")
		}
	}
}
func (f fixture) verifyHistory(t *testing.T, want state, history []change) {
	t.Helper()
	before := f.inventory(t, f.p)
	tx := f.begin(t)
	root, err := restore(f.ctx, tx, f.s, f.store)
	if err != nil {
		t.Fatal("restore", err)
	}
	got, err := root.State()
	if err != nil || got != want || root.Version() != int64(len(history)) || len(root.PendingEvents()) != 0 {
		t.Fatal("replay differs from original state", err)
	}
	all := map[es.TimerRef]timer{}
	for i, ch := range history {
		got, e, err := historical(f.ctx, tx, f.s, int64(i+1))
		if err != nil || got != ch || e.StreamVersion != int64(i+1) || e.EventID < 1 {
			t.Fatal("historical transition differs", i, err)
		}
		if err := corroborateIntent(f.ctx, tx, f.s, e, ch.Intent); err != nil {
			t.Fatal("mapped intent evidence", err)
		}
		for _, tm := range sortedTimers(ch.Before, ch.After) {
			tm.Disposition = expectedDisposition(ch, tm)
			all[tm.Ref] = tm
		}
	}
	timers := make([]timer, 0, len(all))
	for _, tm := range all {
		timers = append(timers, tm)
	}
	sort.Slice(timers, func(i, j int) bool { return timers[i].Ref.Key.TimerID < timers[j].Ref.Key.TimerID })
	if len(timers) != len(before["timers"]) {
		t.Fatal("unexpected retained timer slots")
	}
	for _, tm := range timers {
		status, err := timerEvidence(f.ctx, tx, f.s, tm)
		if err != nil || tm.Disposition == active && !activeStatus(status) || tm.Disposition != active && status != tm.Disposition {
			t.Fatal("exact timer evidence", tm, status, err)
		}
	}
	if err := tx.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	equalInventory(t, before, f.inventory(t, f.p))
}
func (f fixture) duplicate(t *testing.T, c command, original delivery) {
	t.Helper()
	before := f.inventory(t, f.p)
	got, err := execute(f.ctx, f.p, f.store, f.s, c, f.auth, nil, true)
	if err != nil || got.outcome != original.outcome || (c.incoming() && !bytes.Equal(got.Raw, original.Raw)) {
		t.Fatal("original outcome recovery", err)
	}
	equalInventory(t, before, f.inventory(t, f.p))
}
func TestSagaPG16Vectors(t *testing.T) {
	for _, v := range vectors() {
		t.Run(v.id, func(t *testing.T) {
			f := newFixture(t, v.id)
			initial := commandFor("start", 0, input{Kind: start, Due: v.due})
			before := f.inventory(t, f.p)
			d := f.run(t, initial, nil)
			delta(t, before, f.inventory(t, f.p), initial, d)
			first, err := transition(state{Scope: f.s}, initial.Input, d.Now)
			if err != nil || first.After != d.State || first.Intent != d.Intent || d.Version != 1 {
				t.Fatal("start", err)
			}
			history := []change{first}
			s := d.State
			version := d.Version
			type saved struct {
				c command
				d delivery
			}
			originals := []saved{{initial, d}}
			for i, e := range v.steps {
				in := e.makeInput(s)
				c := commandFor(fmt.Sprintf("step-%d", i), version, in)
				var cl *es.TimerClaim
				if c.firing() {
					cl = f.claim(t, in.Ref, time.Minute)
				}
				if in.Kind == dead {
					f.exhaust(t, in.Ref)
				}
				before = f.inventory(t, f.p)
				d, err := execute(f.ctx, f.p, f.store, f.s, c, f.auth, cl, false)
				if e.reject {
					if err == nil {
						t.Fatalf("invalid step %d accepted", i)
					}
					equalInventory(t, before, f.inventory(t, f.p))
					continue
				}
				if err != nil {
					t.Fatalf("step %d (%s): %v", i, in.Kind, err)
				}
				checkExpectation(t, e, s, d.State, d.Intent)
				ch, err := transition(s, in, d.Now)
				if err != nil || ch.After != d.State || ch.Intent != d.Intent || d.Changed == e.noop {
					t.Fatal("persisted transition differs", err)
				}
				if !e.noop {
					version++
					history = append(history, ch)
				}
				if d.Version != version || d.Expected != version-boolInt(d.Changed) || d.Phase != e.phase {
					t.Fatal("version/phase evidence")
				}
				delta(t, before, f.inventory(t, f.p), c, d)
				f.duplicate(t, c, d)
				originals = append(originals, saved{c, d})
				s = d.State
			}
			// A new private root/registry cannot redispatch intents or recreate timers.
			newStore, err := newStore()
			if err != nil {
				t.Fatal(err)
			}
			f.store = newStore
			f.verifyHistory(t, s, history)
			for _, x := range originals {
				f.duplicate(t, x.c, x.d)
			}
			t.Log("SAGA_PG16_VECTOR", v.id, "PASS")
		})
	}
}
func boolInt(v bool) int64 {
	if v {
		return 1
	}
	return 0
}

// Real final lease fence, including a healthy SQL transaction before expiry.
func TestSagaPG16FinalTimerFence(t *testing.T) {
	f := newFixture(t, "final-fence")
	one := f.start(t, past)
	cl := f.claim(t, one.State.Deadline.Ref, 500*time.Millisecond)
	before := f.inventory(t, f.p)
	tx := f.begin(t)
	c := commandFor("ignored", one.Version, one.State.Deadline.firingInput())
	p := f.prepare(t, tx, c, cl, false)
	if p.root.Version() != one.Version {
		t.Fatal("root accepted before COMMIT")
	}
	time.Sleep(600 * time.Millisecond)
	if _, err := finish(f.ctx, tx, p); !errors.Is(err, es.ErrTimerLeaseLost) {
		t.Fatal("final timer fence", err)
	}
	if err := tx.Rollback(f.ctx); err != nil {
		t.Fatal(err)
	}
	equalInventory(t, before, f.inventory(t, f.p))
}
