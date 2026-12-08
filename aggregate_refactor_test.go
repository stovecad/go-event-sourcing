package eventsourcing

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

func TestESRefactorR15_PreflightEntireHistoryBeforeReducers(t *testing.T) {
	root, key := aggregateFixture(t)
	calls := 0
	if err := root.AddPartial(AggregatePartial[aggregateTestState]{Name: "probe", Handlers: map[EventSignature]AggregateReducer[aggregateTestState]{
		{Type: "MemberAdded", SchemaVersion: 1}: func(_ *aggregateTestState, _ json.RawMessage) error {
			calls++
			return nil
		},
	}}); err != nil {
		t.Fatal(err)
	}
	foreign := key
	foreign.OrganizationID = "other-org"
	first := envelope(key, 1, added())
	for _, tc := range []struct {
		name string
		last EventEnvelope
		want error
	}{
		{"foreign", envelope(foreign, 2, removed()), ErrInvalidEvent},
		{"gap", envelope(key, 3, removed()), ErrEventGap},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, _ := root.State()
			if err := root.Rehydrate([]EventEnvelope{first, tc.last}); !errors.Is(err, tc.want) {
				t.Fatalf("wrong preflight error: %v", err)
			}
			after, _ := root.State()
			if calls != 0 || root.Version() != 0 || !reflect.DeepEqual(before, after) {
				t.Fatal("invalid history reached reducer or changed root")
			}
		})
	}
	if err := root.Rehydrate([]EventEnvelope{first}); err != nil || calls != 1 || root.Version() != 1 {
		t.Fatalf("valid retry failed: calls=%d version=%d err=%v", calls, root.Version(), err)
	}
}

func TestESRefactorR15_RejectDifferentUpcasterRegistryBeforeCallbacks(t *testing.T) {
	root, valid, key := upcastRootFixture(t)
	foreignRegistry := NewRegistry()
	calls := 0
	for _, version := range []int{1, 2} {
		if err := foreignRegistry.Register("MemberJoined", version, func(json.RawMessage) error {
			calls++
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	foreign := NewUpcasters(foreignRegistry)
	if err := foreign.SetCurrent("MemberJoined", 2); err != nil {
		t.Fatal(err)
	}
	if err := foreign.Register("MemberJoined", 1, 2, func(p json.RawMessage) (json.RawMessage, error) {
		calls++
		return p, nil
	}); err != nil {
		t.Fatal(err)
	}
	history := []EventEnvelope{envelope(key, 1, oldJoinedEvent("Ada"))}
	if err := root.RehydrateUpcast(history, foreign); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("foreign registry accepted: %v", err)
	}
	if err := root.ApplyHistoryUpcast(history, foreign); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("foreign registry accepted on suffix: %v", err)
	}
	if calls != 0 || root.Version() != 0 {
		t.Fatal("mismatched registry invoked callbacks or advanced root")
	}
	if err := root.RehydrateUpcast(history, valid); err != nil || root.Version() != 1 {
		t.Fatalf("valid replay failed: %v", err)
	}
}

func TestESRefactorR15_DistantTargetFailsWithoutSpeculativeAllocation(t *testing.T) {
	registry := NewRegistry()
	if err := registry.Register("Event", 1, func(json.RawMessage) error { return nil }); err != nil {
		t.Fatal(err)
	}
	u := NewUpcasters(registry)
	if err := u.SetCurrent("Event", int(^uint(0)>>1)); err != nil {
		t.Fatal(err)
	}
	if _, err := u.UpcastEvent(Event{Type: "Event", SchemaVersion: 1, Payload: json.RawMessage(`{}`)}); !errors.Is(err, ErrUpcastGap) {
		t.Fatalf("missing adjacent step: %v", err)
	}
}
