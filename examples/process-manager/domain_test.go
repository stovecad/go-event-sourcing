package main

import (
	"testing"

	es "github.com/stovecad/go-event-sourcing"
)

const future = "2099-01-01T00:00:00Z"
const past = "2000-01-01T00:00:00Z"

func testScope() scope {
	return scope{Context: "reservation-example", Key: es.AggregateKey{OrganizationID: "tenant", AggregateType: "process.reservation.v1", AggregateID: "one"}}
}

func TestPM01BDomain(t *testing.T) {
	s := testScope()
	store, err := newStore()
	if err != nil {
		t.Fatal(err)
	}
	root, err := newRoot(s, store)
	if err != nil {
		t.Fatal(err)
	}
	absent := state{Scope: s}
	first, err := transition(absent, start, es.TimerRef{}, future)
	if err != nil || first.Phase != waiting || first.Ref.Generation != 1 {
		t.Fatal("start", err)
	}
	next, err := transition(first, reschedule, first.Ref, past)
	if err != nil || next.Ref.Generation != 2 || next.Ref.Key != first.Ref.Key {
		t.Fatal("reschedule", err)
	}
	end, err := transition(next, expire, next.Ref, past)
	if err != nil || end.Phase != expired {
		t.Fatal("expire", err)
	}
	if _, err := transition(next, confirm, first.Ref, ""); err == nil {
		t.Fatal("stale timer ref accepted")
	}
	if _, err := transition(absent, observe, es.TimerRef{}, ""); err == nil {
		t.Fatal("absent no-op")
	}
	if _, err := transition(end, start, es.TimerRef{}, future); err == nil {
		t.Fatal("terminal resurrection")
	}
	if _, err := transition(end, confirm, end.Ref, ""); err == nil {
		t.Fatal("terminal mutation")
	}
	if got, err := transition(end, observe, es.TimerRef{}, ""); err != nil || got != end {
		t.Fatal("terminal no-op", err)
	}
	for _, ch := range []change{{Kind: start, Before: absent, After: first}, {Kind: reschedule, Before: first, After: next}, {Kind: expire, Before: next, After: end}} {
		e, err := codec.Encode(ch)
		if err != nil || root.Record(e) != nil {
			t.Fatal("typed stage", err)
		}
	}
	got, err := root.State()
	if err != nil || got != end || root.Version() != 0 || len(root.PendingEvents()) != 3 {
		t.Fatal("staged state/version", err)
	}
	got.Phase = "mutated"
	if again, _ := root.State(); again != end {
		t.Fatal("state alias")
	}
	pending := root.PendingEvents()
	pending[0].Payload[0] = 'x'
	if root.PendingEvents()[0].Payload[0] != '{' {
		t.Fatal("pending alias")
	}
	if err := root.DiscardPending(); err != nil {
		t.Fatal(err)
	}
	if got, _ := root.State(); got != absent {
		t.Fatal("discard")
	}
	foreign := s
	foreign.Context = "foreign"
	foreignRoot, err := newRoot(foreign, store)
	if err != nil {
		t.Fatal(err)
	}
	e, err := codec.Encode(change{Kind: start, Before: absent, After: first})
	if err != nil || foreignRoot.Record(e) == nil {
		t.Fatal("cross-context creation identity accepted")
	}
	other := s
	other.Key.AggregateType = "process.reservation-other.v1"
	c := command{ID: "id", Actor: "actor", Kind: start, Due: future}
	if other.timer().Key.TimerID == s.timer().Key.TimerID || other.fence() == s.fence() || c.digest(other) == c.digest(s) || c.commitID(other) == c.commitID(s) {
		t.Fatal("scope identity alias")
	}
	t.Log("PM01B_PURE_DOMAIN_IDENTITY PASS")
}
