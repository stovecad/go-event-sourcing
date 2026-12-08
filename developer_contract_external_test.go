package eventsourcing_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	es "github.com/stovecad/go-event-sourcing"
)

type contractState struct {
	Labels []string
}

type contractLabelV1 struct {
	Name string `json:"name"`
}

type contractLabelV2 struct {
	Label string `json:"label"`
}

func TestESRefactorR17_ExternalDomainUsesOnlyPublicContracts(t *testing.T) {
	registry := es.NewRegistry()
	v1 := es.TypedEventCodec[contractLabelV1]{
		Type: "LabelAdded", SchemaVersion: 1,
		Validate: func(e contractLabelV1) error {
			if e.Name == "" {
				return errors.New("empty name")
			}
			return nil
		},
	}
	v2 := es.TypedEventCodec[contractLabelV2]{
		Type: "LabelAdded", SchemaVersion: 2,
		Validate: func(e contractLabelV2) error {
			if e.Label == "" {
				return errors.New("empty label")
			}
			return nil
		},
	}
	if err := v1.Register(registry); err != nil {
		t.Fatal(err)
	}
	if err := v2.Register(registry); err != nil {
		t.Fatal(err)
	}
	upcasters := es.NewUpcasters(registry)
	if err := upcasters.SetCurrent(v2.Type, v2.SchemaVersion); err != nil {
		t.Fatal(err)
	}
	if err := upcasters.Register(v1.Type, 1, 2, func(payload json.RawMessage) (json.RawMessage, error) {
		old, err := v1.DecodePayload(payload)
		if err != nil {
			return nil, err
		}
		event, err := v2.Encode(contractLabelV2{Label: old.Name})
		return event.Payload, err
	}); err != nil {
		t.Fatal(err)
	}
	key := es.AggregateKey{OrganizationID: "org", AggregateType: "LabelSet", AggregateID: "set"}
	root, err := es.NewAggregateRoot(key, contractState{}, func(s contractState) (contractState, error) {
		return contractState{Labels: append([]string(nil), s.Labels...)}, nil
	}, registry)
	if err != nil {
		t.Fatal(err)
	}
	reducer, err := es.TypedAggregateReducer(v2, func(s *contractState, e contractLabelV2) error {
		s.Labels = append(s.Labels, e.Label)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(es.AggregatePartial[contractState]{
		Name: "labels", Handlers: map[es.EventSignature]es.AggregateReducer[contractState]{v2.Signature(): reducer},
	}); err != nil {
		t.Fatal(err)
	}
	// Synthetic historical fixture, not a claimed database commit.
	old, err := v1.Encode(contractLabelV1{Name: "legacy"})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.RehydrateUpcast([]es.EventEnvelope{{
		Key: key, StreamVersion: 1, Type: old.Type, SchemaVersion: old.SchemaVersion, Payload: old.Payload,
	}}, upcasters); err != nil {
		t.Fatal(err)
	}
	codec := es.SnapshotCodec[contractState]{
		SchemaVersion: 1,
		Encode:        func(s contractState) (json.RawMessage, error) { return json.Marshal(s) },
		Decode: func(b json.RawMessage) (contractState, error) {
			var s contractState
			err := json.Unmarshal(b, &s)
			return s, err
		},
	}
	snapshot, err := es.SnapshotFromAggregate(root, codec)
	if err != nil || snapshot.StreamVersion != 1 || es.VerifySnapshot(snapshot) != nil {
		t.Fatalf("snapshot contract: %+v %v", snapshot, err)
	}
	next, err := v2.Encode(contractLabelV2{Label: "current"})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.Record(next); err != nil {
		t.Fatal(err)
	}
	if _, err := es.SnapshotFromAggregate(root, codec); !errors.Is(err, es.ErrInvalidSnapshot) {
		t.Fatalf("pending state escaped into snapshot: %v", err)
	}
	pending := root.PendingEvents()
	pending[0].Payload[0] = 'X'
	if !json.Valid(root.PendingEvents()[0].Payload) {
		t.Fatal("pending event payload aliases external caller")
	}
	state, err := root.State()
	if err != nil || !reflect.DeepEqual(state.Labels, []string{"legacy", "current"}) || root.Version() != 1 {
		t.Fatalf("working state: %+v %v", state, err)
	}
	state.Labels[0] = "changed"
	if err := root.DiscardPending(); err != nil {
		t.Fatal(err)
	}
	state, err = root.State()
	if err != nil || !reflect.DeepEqual(state.Labels, []string{"legacy"}) || len(root.PendingEvents()) != 0 {
		t.Fatalf("discard contract: %+v %v", state, err)
	}
	store := es.Store{Registry: registry}
	if store.Registry != registry || root.Key() != key {
		t.Fatal("registry/key contract changed")
	}
}
