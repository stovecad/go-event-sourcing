package eventsourcing

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func upcastFixture(t *testing.T) (*Registry, *Upcasters) {
	t.Helper()
	r := NewRegistry()
	validators := []struct {
		version int
		field   string
	}{{1, "name"}, {2, "displayName"}, {3, "displayName"}}
	for _, v := range validators {
		field := v.field
		if err := r.Register("MemberJoined", v.version, func(data json.RawMessage) error {
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(data, &fields); err != nil || fields[field] == nil {
				return errors.New("invalid-private-payload")
			}
			if field == "displayName" && v.version == 3 && fields["active"] == nil {
				return errors.New("missing-private-active")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	u := NewUpcasters(r)
	if err := u.SetCurrent("MemberJoined", 3); err != nil {
		t.Fatal(err)
	}
	if err := u.Register("MemberJoined", 1, 2, func(payload json.RawMessage) (json.RawMessage, error) {
		var old struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(payload, &old); err != nil {
			return nil, err
		}
		return json.Marshal(struct {
			DisplayName string `json:"displayName"`
		}{old.Name})
	}); err != nil {
		t.Fatal(err)
	}
	if err := u.Register("MemberJoined", 2, 3, func(payload json.RawMessage) (json.RawMessage, error) {
		var old struct {
			DisplayName string `json:"displayName"`
		}
		if err := json.Unmarshal(payload, &old); err != nil {
			return nil, err
		}
		return json.Marshal(struct {
			DisplayName string `json:"displayName"`
			Active      bool   `json:"active"`
		}{old.DisplayName, true})
	}); err != nil {
		t.Fatal(err)
	}
	return r, u
}

func oldJoinedEvent(name string) Event {
	return Event{Type: "MemberJoined", SchemaVersion: 1, Payload: json.RawMessage(`{"name":"` + name + `"}`)}
}

func TestESGO01b2_V1ToV3ChainAndUnchangedMetadata(t *testing.T) {
	_, u := upcastFixture(t)
	original := EventEnvelope{
		EventID: 99, Key: AggregateKey{OrganizationID: "org-A", AggregateType: "Member", AggregateID: "1"},
		StreamVersion: 7, Type: "MemberJoined", SchemaVersion: 1,
		Payload: oldJoinedEvent("Ada").Payload, CommitID: "commit", Ordinal: 4,
		CommandID: "cmd", ActorID: "trusted", CorrelationID: "corr", CausationID: "cause",
		ServerOccurredAt: time.Date(2026, 11, 22, 0, 0, 0, 0, time.UTC),
	}
	before := append(json.RawMessage(nil), original.Payload...)
	converted, err := u.UpcastEnvelope(original)
	if err != nil {
		t.Fatal(err)
	}
	if original.SchemaVersion != 1 || !bytes.Equal(original.Payload, before) || converted.SchemaVersion != 3 {
		t.Fatal("historical envelope was modified or wrong target schema")
	}
	want := converted
	want.SchemaVersion = original.SchemaVersion
	want.Payload = original.Payload
	if !reflect.DeepEqual(want, original) {
		t.Fatal("upcaster changed immutable stream/actor/time metadata")
	}
	var result struct {
		DisplayName string `json:"displayName"`
		Active      bool   `json:"active"`
	}
	if err := json.Unmarshal(converted.Payload, &result); err != nil || result.DisplayName != "Ada" || !result.Active {
		t.Fatalf("incorrect v3 payload %+v: %v", result, err)
	}
	converted.Payload[0] = 'X'
	if !json.Valid(original.Payload) || !bytes.Equal(original.Payload, before) {
		t.Fatal("upcast result aliased immutable persisted payload")
	}
}

func TestESGO01b2_CurrentVersionDeepCopyAndOriginalImmutability(t *testing.T) {
	_, u := upcastFixture(t)
	ev := Event{Type: "MemberJoined", SchemaVersion: 3, Payload: json.RawMessage(`{"displayName":"Ada","active":true}`)}
	got, err := u.UpcastEvent(ev)
	if err != nil || got.SchemaVersion != 3 || !bytes.Equal(got.Payload, ev.Payload) {
		t.Fatalf("current schema should be identity upcast: %+v %v", got, err)
	}
	got.Payload[1] = 'X'
	if !json.Valid(ev.Payload) {
		t.Fatal("current schema identity upcast aliased caller's memory")
	}
}

func TestESGO01b2_MissingStepFutureVersionAndBadRegistration(t *testing.T) {
	r, u := upcastFixture(t)
	if err := u.Register("MemberJoined", 1, 3, func(p json.RawMessage) (json.RawMessage, error) { return p, nil }); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("nonadjacent upcast accepted: %v", err)
	}
	if err := u.Register("MemberJoined", 1, 2, func(p json.RawMessage) (json.RawMessage, error) { return p, nil }); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("duplicate edge accepted: %v", err)
	}
	if err := u.SetCurrent("MemberJoined", 2); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("current target changed while running: %v", err)
	}
	if err := u.Register("MemberJoined", 3, 4, func(p json.RawMessage) (json.RawMessage, error) { return p, nil }); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("step above current target accepted: %v", err)
	}
	broken := NewUpcasters(r)
	if err := broken.SetCurrent("MemberJoined", 3); err != nil {
		t.Fatal(err)
	}
	if _, err := broken.UpcastEvent(oldJoinedEvent("Ada")); !errors.Is(err, ErrUpcastGap) {
		t.Fatalf("broken chain did not fail closed: %v", err)
	}
	if _, err := u.UpcastEvent(Event{Type: "MemberJoined", SchemaVersion: 4, Payload: json.RawMessage(`{}`)}); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("future version accepted: %v", err)
	}
	if _, err := u.UpcastEvent(Event{Type: "Other", SchemaVersion: 1, Payload: json.RawMessage(`{}`)}); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("unknown event accepted: %v", err)
	}
}

func TestESGO01b2_RedactsCallbackFailuresAndRejectsMalformedJSON(t *testing.T) {
	r := NewRegistry()
	for _, version := range []int{1, 2} {
		if err := r.Register("Private", version, func(json.RawMessage) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	for _, example := range []struct {
		name string
		fn   EventUpcast
	}{
		{"private error", func(json.RawMessage) (json.RawMessage, error) { return nil, errors.New("ssn-999-sensitive") }},
		{"invalid JSON", func(json.RawMessage) (json.RawMessage, error) { return json.RawMessage(`{"bad"`), nil }},
	} {
		t.Run(example.name, func(t *testing.T) {
			u := NewUpcasters(r)
			if err := u.SetCurrent("Private", 2); err != nil {
				t.Fatal(err)
			}
			if err := u.Register("Private", 1, 2, example.fn); err != nil {
				t.Fatal(err)
			}
			_, err := u.UpcastEvent(Event{Type: "Private", SchemaVersion: 1, Payload: json.RawMessage(`{}`)})
			if !errors.Is(err, ErrUpcastFailed) || strings.Contains(err.Error(), "ssn-999") {
				t.Fatalf("unredacted/bad error %v", err)
			}
		})
	}
}

func TestESGO01b2_HistoryAllOrNothingAndNoAlias(t *testing.T) {
	_, u := upcastFixture(t)
	key := AggregateKey{OrganizationID: "o", AggregateType: "Member", AggregateID: "m"}
	history := []EventEnvelope{
		{Key: key, StreamVersion: 1, Type: "MemberJoined", SchemaVersion: 1, Payload: oldJoinedEvent("Ada").Payload},
		{Key: key, StreamVersion: 2, Type: "MemberJoined", SchemaVersion: 2, Payload: json.RawMessage(`{}`)},
	}
	got, err := u.UpcastHistory(history)
	if err == nil || got != nil {
		t.Fatalf("partially upcast invalid history: %v / %+v", err, got)
	}
	if history[0].SchemaVersion != 1 || !bytes.Equal(history[0].Payload, oldJoinedEvent("Ada").Payload) {
		t.Fatal("failure mutated original history")
	}
	history = history[:1]
	got, err = u.UpcastHistory(history)
	if err != nil || len(got) != 1 || got[0].SchemaVersion != 3 {
		t.Fatalf("valid history failed %+v %v", got, err)
	}
	got[0].Payload[0] = 'X'
	if !json.Valid(history[0].Payload) {
		t.Fatal("result aliased persisted source")
	}
}

type upcastState struct {
	Name   string
	Active bool
	Count  int
}

func upcastRootFixture(t *testing.T) (*AggregateRoot[upcastState], *Upcasters, AggregateKey) {
	t.Helper()
	r, u := upcastFixture(t)
	key := AggregateKey{OrganizationID: "org-1", AggregateType: "Member", AggregateID: "member-1"}
	root, err := NewAggregateRoot(key, upcastState{}, func(s upcastState) (upcastState, error) { return s, nil }, r)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(AggregatePartial[upcastState]{Name: "membership-current", Handlers: map[EventSignature]AggregateReducer[upcastState]{
		{Type: "MemberJoined", SchemaVersion: 3}: func(s *upcastState, p json.RawMessage) error {
			var v struct {
				DisplayName string `json:"displayName"`
				Active      bool   `json:"active"`
			}
			if err := json.Unmarshal(p, &v); err != nil {
				return err
			}
			s.Name = v.DisplayName
			s.Active = v.Active
			s.Count++
			return nil
		},
	}}); err != nil {
		t.Fatal(err)
	}
	return root, u, key
}

func TestESGO01b2_RehydrateLegacyAndIncrementalCurrentReplay(t *testing.T) {
	root, u, key := upcastRootFixture(t)
	history := []EventEnvelope{{Key: key, StreamVersion: 1, Type: "MemberJoined", SchemaVersion: 1, Payload: oldJoinedEvent("Ada").Payload}}
	if err := root.RehydrateUpcast(history, u); err != nil {
		t.Fatal(err)
	}
	state, _ := root.State()
	if root.Version() != 1 || state.Name != "Ada" || !state.Active || state.Count != 1 {
		t.Fatalf("wrong legacy replay %+v version %d", state, root.Version())
	}
	current := EventEnvelope{Key: key, StreamVersion: 2, Type: "MemberJoined", SchemaVersion: 3, Payload: json.RawMessage(`{"displayName":"Grace","active":true}`)}
	if err := root.ApplyHistoryUpcast([]EventEnvelope{current}, u); err != nil {
		t.Fatal(err)
	}
	state, _ = root.State()
	if root.Version() != 2 || state.Name != "Grace" || state.Count != 2 {
		t.Fatalf("wrong incremental replay %+v version %d", state, root.Version())
	}
	if err := root.RehydrateUpcast(history, u); err != nil {
		t.Fatal(err)
	}
	state, _ = root.State()
	if root.Version() != 1 || state.Count != 1 || state.Name != "Ada" {
		t.Fatal("repeat rehydrate not deterministic")
	}
}

func TestESGO01b2_UpcastReducerFailureAtomicAndForeignScopeRejectedFirst(t *testing.T) {
	root, u, key := upcastRootFixture(t)
	if err := root.RehydrateUpcast([]EventEnvelope{{Key: key, StreamVersion: 1, Type: "MemberJoined", SchemaVersion: 1, Payload: oldJoinedEvent("Ada").Payload}}, u); err != nil {
		t.Fatal(err)
	}
	state, _ := root.State()
	bad := []EventEnvelope{{Key: key, StreamVersion: 2, Type: "MemberJoined", SchemaVersion: 1, Payload: oldJoinedEvent("Grace").Payload},
		{Key: key, StreamVersion: 3, Type: "MemberJoined", SchemaVersion: 1, Payload: json.RawMessage(`{"bad":"sensitive"}`)}}
	if err := root.ApplyHistoryUpcast(bad, u); err == nil {
		t.Fatal("invalid later event accepted")
	}
	after, _ := root.State()
	if root.Version() != 1 || !reflect.DeepEqual(after, state) {
		t.Fatal("failed upcast partially applied to root")
	}
	// Invalid tenant fails BEFORE any upcaster; no legacy transformation allowed.
	foreign := key
	foreign.OrganizationID = "tenant-other"
	if err := root.ApplyHistoryUpcast([]EventEnvelope{{Key: foreign, StreamVersion: 2, Type: "MemberJoined", SchemaVersion: 1, Payload: json.RawMessage(`{}`)}}, u); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("foreign event reached upcaster: %v", err)
	}
	if err := root.ApplyHistoryUpcast([]EventEnvelope{{Key: key, StreamVersion: 3, Type: "MemberJoined", SchemaVersion: 1, Payload: oldJoinedEvent("Z").Payload}}, u); !errors.Is(err, ErrEventGap) {
		t.Fatalf("gap reached upcaster: %v", err)
	}
	if err := root.Record(Event{Type: "MemberJoined", SchemaVersion: 3, Payload: json.RawMessage(`{"displayName":"Local","active":true}`)}); err != nil {
		t.Fatal(err)
	}
	if err := root.RehydrateUpcast(nil, u); !errors.Is(err, ErrPendingEvents) {
		t.Fatalf("pending discarded by replay: %v", err)
	}
}

func TestESGO01b2_ConcurrentReadersAreDeterministic(t *testing.T) {
	_, u := upcastFixture(t)
	const workers = 24
	var wg sync.WaitGroup
	errch := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				got, err := u.UpcastEvent(oldJoinedEvent("Ada"))
				if err != nil {
					errch <- err
					return
				}
				if got.SchemaVersion != 3 || !json.Valid(got.Payload) {
					errch <- errors.New("wrong concurrent result")
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errch)
	for err := range errch {
		t.Fatal(err)
	}
}
