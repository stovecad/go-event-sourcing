package eventsourcing

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
)

type aggregateTestState struct {
	Members map[string]string
	Actions []string
	Count   int
}

func cloneAggregateTestState(v aggregateTestState) (aggregateTestState, error) {
	copyOf := aggregateTestState{Members: make(map[string]string, len(v.Members)), Actions: append([]string(nil), v.Actions...), Count: v.Count}
	for key, role := range v.Members {
		copyOf.Members[key] = role
	}
	return copyOf, nil
}

func aggregateFixture(t *testing.T) (*AggregateRoot[aggregateTestState], AggregateKey) {
	t.Helper()
	key := AggregateKey{OrganizationID: "org-test", AggregateType: "Membership", AggregateID: "member-1"}
	registry := NewRegistry()
	if err := registry.Register("MemberAdded", 1, func(payload json.RawMessage) error {
		var value struct {
			User string `json:"user"`
			Role string `json:"role"`
		}
		if err := json.Unmarshal(payload, &value); err != nil || value.User == "" || value.Role == "" {
			return errors.New("secret input rejected")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := registry.Register("MemberRemoved", 1, func(payload json.RawMessage) error {
		if string(payload) != `{}` {
			return errors.New("invalid removal")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	root, err := NewAggregateRoot(key, aggregateTestState{Members: map[string]string{}}, cloneAggregateTestState, registry)
	if err != nil {
		t.Fatal(err)
	}
	membership := AggregatePartial[aggregateTestState]{Name: "members", Handlers: map[EventSignature]AggregateReducer[aggregateTestState]{
		{Type: "MemberAdded", SchemaVersion: 1}: func(s *aggregateTestState, payload json.RawMessage) error {
			var v struct {
				User string `json:"user"`
				Role string `json:"role"`
			}
			if err := json.Unmarshal(payload, &v); err != nil {
				return err
			}
			s.Members[v.User] = v.Role
			return nil
		},
		{Type: "MemberRemoved", SchemaVersion: 1}: func(s *aggregateTestState, _ json.RawMessage) error {
			delete(s.Members, "alice")
			return nil
		},
	}}
	if err := root.AddPartial(membership); err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(AggregatePartial[aggregateTestState]{Name: "timeline", Handlers: map[EventSignature]AggregateReducer[aggregateTestState]{
		{Type: "MemberAdded", SchemaVersion: 1}: func(s *aggregateTestState, _ json.RawMessage) error {
			s.Actions = append(s.Actions, "member-added")
			s.Count++
			return nil
		},
		{Type: "MemberRemoved", SchemaVersion: 1}: func(s *aggregateTestState, _ json.RawMessage) error {
			s.Actions = append(s.Actions, "member-removed")
			s.Count++
			return nil
		},
	}}); err != nil {
		t.Fatal(err)
	}
	return root, key
}

func added() Event {
	return Event{Type: "MemberAdded", SchemaVersion: 1, Payload: json.RawMessage(`{"user":"alice","role":"editor"}`)}
}
func removed() Event {
	return Event{Type: "MemberRemoved", SchemaVersion: 1, Payload: json.RawMessage(`{}`)}
}
func envelope(key AggregateKey, version int64, ev Event) EventEnvelope {
	return EventEnvelope{Key: key, StreamVersion: version, Type: ev.Type, SchemaVersion: ev.SchemaVersion, Payload: append(json.RawMessage(nil), ev.Payload...)}
}

func TestESGO01b_RecordsTwoPartialsAndDoesNotAliasPayloadOrState(t *testing.T) {
	root, _ := aggregateFixture(t)
	ev := added()
	if err := root.Record(ev); err != nil {
		t.Fatal(err)
	}
	ev.Payload[0] = 'X'
	if root.Version() != 0 {
		t.Fatalf("pending advanced persisted version: %d", root.Version())
	}
	s, err := root.State()
	if err != nil {
		t.Fatal(err)
	}
	if s.Members["alice"] != "editor" || s.Count != 1 || !reflect.DeepEqual(s.Actions, []string{"member-added"}) {
		t.Fatalf("wrong state: %#v", s)
	}
	s.Members["alice"] = "owner"
	s.Actions[0] = "mutated"
	pending := root.PendingEvents()
	pending[0].Payload[0] = 'X'
	original, err := root.State()
	if err != nil {
		t.Fatal(err)
	}
	if original.Members["alice"] != "editor" || original.Actions[0] != "member-added" || !json.Valid(root.PendingEvents()[0].Payload) {
		t.Fatal("caller mutated aggregate memory")
	}
	if err := root.Record(removed()); err != nil {
		t.Fatal(err)
	}
	if got := root.PendingEvents(); len(got) != 2 {
		t.Fatalf("pending len=%d", len(got))
	}
	if err := root.AddPartial(AggregatePartial[aggregateTestState]{Name: "late", Handlers: map[EventSignature]AggregateReducer[aggregateTestState]{{Type: "MemberAdded", SchemaVersion: 1}: func(*aggregateTestState, json.RawMessage) error { return nil }}}); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("registered late partial: %v", err)
	}
}

func TestESGO01b_RollbackThenCommitAcknowledgement(t *testing.T) {
	root, key := aggregateFixture(t)
	if err := root.Record(added()); err != nil {
		t.Fatal(err)
	}
	if err := root.DiscardPending(); err != nil {
		t.Fatal(err)
	}
	s, _ := root.State()
	if s.Count != 0 || len(s.Members) != 0 || root.Version() != 0 || len(root.PendingEvents()) != 0 {
		t.Fatal("rollback did not restore state")
	}
	if err := root.Record(added()); err != nil {
		t.Fatal(err)
	}
	if err := root.Record(removed()); err != nil {
		t.Fatal(err)
	}
	batch := []EventEnvelope{envelope(key, 1, added()), envelope(key, 2, removed())}
	wrong := append([]EventEnvelope(nil), batch...)
	wrong[1].StreamVersion = 3
	if err := root.AcceptCommitted(wrong); !errors.Is(err, ErrCommitMismatch) {
		t.Fatalf("accepted mismatched commit: %v", err)
	}
	if root.Version() != 0 || len(root.PendingEvents()) != 2 {
		t.Fatal("mismatch changed version/pending")
	}
	if err := root.AcceptCommitted(batch); err != nil {
		t.Fatal(err)
	}
	if root.Version() != 2 || len(root.PendingEvents()) != 0 {
		t.Fatal("commit ack version/pending mismatch")
	}
	if err := root.Record(added()); err != nil {
		t.Fatal(err)
	}
	if err := root.DiscardPending(); err != nil {
		t.Fatal(err)
	}
	s, _ = root.State()
	if _, exists := s.Members["alice"]; exists || s.Count != 2 {
		t.Fatalf("reverted to wrong committed state %#v", s)
	}
}

func TestESGO01b_RehydrateAndIncrementalHistoryAtomic(t *testing.T) {
	root, key := aggregateFixture(t)
	history := []EventEnvelope{envelope(key, 1, added()), envelope(key, 2, removed()), envelope(key, 3, added())}
	if err := root.Rehydrate(history); err != nil {
		t.Fatal(err)
	}
	one, _ := root.State()
	if one.Members["alice"] != "editor" || one.Count != 3 || root.Version() != 3 {
		t.Fatalf("wrong replay: %#v %d", one, root.Version())
	}
	wrongKey := key
	wrongKey.OrganizationID = "other-org"
	invalid := []EventEnvelope{envelope(key, 4, removed()), envelope(wrongKey, 5, added())}
	if err := root.ApplyHistory(invalid); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("expected foreign scope deny, got %v", err)
	}
	unchanged, _ := root.State()
	if root.Version() != 3 || !reflect.DeepEqual(one, unchanged) {
		t.Fatal("failed replay partially changed aggregate")
	}
	if err := root.ApplyHistory([]EventEnvelope{envelope(key, 5, added())}); !errors.Is(err, ErrEventGap) {
		t.Fatalf("expected gap, got %v", err)
	}
	if err := root.ApplyHistory([]EventEnvelope{envelope(key, 4, removed())}); err != nil {
		t.Fatal(err)
	}
	if root.Version() != 4 {
		t.Fatal("incremental version incorrect")
	}
	if err := root.Rehydrate(history); err != nil {
		t.Fatal(err)
	}
	replayed, _ := root.State()
	if root.Version() != 3 || !reflect.DeepEqual(one, replayed) {
		t.Fatal("full rehydrate not deterministic")
	}
}

func TestESGO01b_ReducerFailureIsAtomicAndRedacted(t *testing.T) {
	root, _ := aggregateFixture(t)
	if err := root.AddPartial(AggregatePartial[aggregateTestState]{Name: "rejector", Handlers: map[EventSignature]AggregateReducer[aggregateTestState]{{Type: "MemberAdded", SchemaVersion: 1}: func(s *aggregateTestState, _ json.RawMessage) error {
		s.Count += 999
		return errors.New("secret-session-token")
	}}}); err != nil {
		t.Fatal(err)
	}
	err := root.Record(added())
	if !errors.Is(err, ErrInvalidEvent) || strings.Contains(err.Error(), "secret-session-token") {
		t.Fatalf("reducer error leaked/accepted: %v", err)
	}
	state, _ := root.State()
	if state.Count != 0 || len(state.Members) != 0 || len(root.PendingEvents()) != 0 {
		t.Fatal("partial reducer failure mutated state")
	}
}

func TestESGO01b_RejectsUnknownSchemaGapAndPendingHistory(t *testing.T) {
	root, key := aggregateFixture(t)
	unknown := Event{Type: "MemberAdded", SchemaVersion: 99, Payload: added().Payload}
	if err := root.Record(unknown); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("unexpected schema accepted: %v", err)
	}
	if err := root.Rehydrate([]EventEnvelope{envelope(key, 2, added())}); !errors.Is(err, ErrEventGap) {
		t.Fatalf("gap accepted: %v", err)
	}
	if err := root.Record(added()); err != nil {
		t.Fatal(err)
	}
	if err := root.Rehydrate([]EventEnvelope{envelope(key, 1, added())}); !errors.Is(err, ErrPendingEvents) {
		t.Fatalf("pending discarded by replay: %v", err)
	}
	if err := root.ApplyHistory([]EventEnvelope{envelope(key, 1, added())}); !errors.Is(err, ErrPendingEvents) {
		t.Fatalf("pending history accepted: %v", err)
	}
}

func TestESGO01b_DuplicateOrMalformedPartialRejected(t *testing.T) {
	root, _ := aggregateFixture(t)
	err := root.AddPartial(AggregatePartial[aggregateTestState]{Name: "members", Handlers: map[EventSignature]AggregateReducer[aggregateTestState]{{Type: "MemberAdded", SchemaVersion: 1}: func(*aggregateTestState, json.RawMessage) error { return nil }}})
	if !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("duplicate partial accepted: %v", err)
	}
	err = root.AddPartial(AggregatePartial[aggregateTestState]{Name: "invalid", Handlers: map[EventSignature]AggregateReducer[aggregateTestState]{{Type: "MemberAdded", SchemaVersion: 0}: nil}})
	if !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("invalid partial accepted: %v", err)
	}
}
