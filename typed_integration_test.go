package eventsourcing

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

type typedMembershipInvited struct {
	Role string `json:"role"`
}

type typedMembershipState struct {
	Role  string
	Count int
}

func fixtureTypedCodec() TypedEventCodec[typedMembershipInvited] {
	return TypedEventCodec[typedMembershipInvited]{
		Type: "TypedMembershipInvited", SchemaVersion: 1,
		Validate: func(payload typedMembershipInvited) error {
			if payload.Role == "" {
				return errors.New("secret validation error with user payload")
			}
			return nil
		},
	}
}

func fixtureTypedRoot(t *testing.T, registry *Registry) *AggregateRoot[typedMembershipState] {
	t.Helper()
	root, err := NewAggregateRoot(fixtureKey("typed-adapter"), typedMembershipState{},
		func(s typedMembershipState) (typedMembershipState, error) { return s, nil },
		registry)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := TypedAggregateReducer(fixtureTypedCodec(), func(s *typedMembershipState, event typedMembershipInvited) error {
		s.Role = event.Role
		s.Count++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(AggregatePartial[typedMembershipState]{
		Name: "typed-membership",
		Handlers: map[EventSignature]AggregateReducer[typedMembershipState]{
			fixtureTypedCodec().Signature(): handler,
		},
	}); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestESGO01j_TypedCodecRoundTripAndRootHandler(t *testing.T) {
	registry := NewRegistry()
	codec := fixtureTypedCodec()
	if err := codec.Register(registry); err != nil {
		t.Fatal(err)
	}
	if err := codec.Register(registry); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("duplicate typed registration accepted: %v", err)
	}
	root := fixtureTypedRoot(t, registry)
	event, err := codec.Encode(typedMembershipInvited{Role: "builder"})
	if err != nil {
		t.Fatal(err)
	}
	if event.Type != codec.Type || event.SchemaVersion != 1 || !json.Valid(event.Payload) {
		t.Fatalf("wrong typed encoded envelope: %+v", event)
	}
	if err := registry.Validate(event); err != nil {
		t.Fatal(err)
	}
	if err := root.Record(event); err != nil {
		t.Fatal(err)
	}
	value, err := root.State()
	if err != nil || value.Role != "builder" || value.Count != 1 || root.Version() != 0 {
		t.Fatalf("typed domain reducer failed: state=%+v v=%d err=%v", value, root.Version(), err)
	}
	pending := root.PendingEvents()
	if len(pending) != 1 || !json.Valid(pending[0].Payload) {
		t.Fatal("typed pending event was not saved")
	}
	event.Payload[0] = '!'
	pending[0].Payload[0] = '!'
	if !json.Valid(root.PendingEvents()[0].Payload) {
		t.Fatal("caller mutated internal pending payload")
	}
	decoded, err := codec.Decode(root.PendingEvents()[0])
	if err != nil || decoded.Role != "builder" {
		t.Fatalf("cannot decode pending typed event: %+v err=%v", decoded, err)
	}
	envelope := EventEnvelope{Type: codec.Type, SchemaVersion: codec.SchemaVersion,
		Payload: root.PendingEvents()[0].Payload}
	fromEnvelope, err := codec.DecodeEnvelope(envelope)
	if err != nil || fromEnvelope.Role != "builder" {
		t.Fatalf("typed envelope decode: %+v err=%v", fromEnvelope, err)
	}
	if err := root.DiscardPending(); err != nil {
		t.Fatal(err)
	}
}

func TestESGO01j_TypedCodecRejectsUnknownsWrongVersionAndSecretFailures(t *testing.T) {
	codec := fixtureTypedCodec()
	invalidPayloads := []json.RawMessage{
		[]byte(`{"role":""}`),
		[]byte(`{"role":"reader","unknown":true}`),
		[]byte(`null`),
		[]byte(`{"role":"reader"} {"role":"admin"}`),
		[]byte(`{"role":7}`),
		[]byte(`{"role":`),
	}
	for i, payload := range invalidPayloads {
		_, err := codec.DecodePayload(payload)
		if !errors.Is(err, ErrInvalidEvent) ||
			strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "role") {
			t.Fatalf("invalid payload %d was accepted or exposed: %v", i, err)
		}
	}
	if _, err := codec.Encode(typedMembershipInvited{}); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("invalid typed event was encoded: %v", err)
	}
	if _, err := codec.Decode(Event{Type: "OtherEvent", SchemaVersion: 1,
		Payload: []byte(`{"role":"reader"}`)}); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("cross-type decode accepted: %v", err)
	}
	if _, err := codec.Decode(Event{Type: codec.Type, SchemaVersion: 2,
		Payload: []byte(`{"role":"reader"}`)}); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("unsupported schema decode accepted: %v", err)
	}
	registry := NewRegistry()
	if err := codec.Register(registry); err != nil {
		t.Fatal(err)
	}
	if err := registry.Validate(Event{Type: codec.Type, SchemaVersion: 1,
		Payload: []byte(`{"role":"reader","unknown":42}`)}); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("registry bypassed strict typed validation: %v", err)
	}
	_, err := TypedAggregateReducer(codec, func(_ *typedMembershipState, _ typedMembershipInvited) error {
		return errors.New("unused")
	})
	if err != nil {
		t.Fatal(err)
	}
	rejecting, err := TypedAggregateReducer(codec, func(_ *typedMembershipState, _ typedMembershipInvited) error {
		return errors.New("secret downstream domain data")
	})
	if err != nil {
		t.Fatal(err)
	}
	state := typedMembershipState{}
	if err := rejecting(&state, []byte(`{"role":"reader"}`)); !errors.Is(err, ErrInvalidEvent) ||
		strings.Contains(err.Error(), "secret") {
		t.Fatalf("typed reducer leaked domain error: %v", err)
	}
	if state != (typedMembershipState{}) {
		t.Fatal("typed reducer unexpectedly mutated domain state")
	}
}

func TestTypedCodecRejectsDuplicateJSONKeys(t *testing.T) {
	type fields struct {
		A int `json:"a"`
		B int `json:"b"`
	}
	type payload struct {
		Data []fields `json:"data"`
	}
	codec := TypedEventCodec[payload]{
		Type: "TypedDuplicateKeys", SchemaVersion: 1,
		Validate: func(payload) error { return nil },
	}
	registry := NewRegistry()
	if err := codec.Register(registry); err != nil {
		t.Fatal(err)
	}
	root, err := NewAggregateRoot(fixtureKey("typed-duplicate"), 0, func(s int) (int, error) {
		return s, nil
	}, registry)
	if err != nil {
		t.Fatal(err)
	}
	reducer, err := TypedAggregateReducer(codec, func(state *int, event payload) error {
		for _, item := range event.Data {
			*state += item.A + item.B
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(AggregatePartial[int]{
		Name: "typed",
		Handlers: map[EventSignature]AggregateReducer[int]{
			codec.Signature(): reducer,
		},
	}); err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{
		`{"data":[{"a":1}],"data":[{"b":2}]}`,
		`{"data":[{"a":1,"\u0061":2}]}`,
	} {
		err := root.Record(Event{Type: codec.Type, SchemaVersion: codec.SchemaVersion, Payload: json.RawMessage(input)})
		if !errors.Is(err, ErrInvalidEvent) || len(root.PendingEvents()) != 0 {
			t.Fatalf("duplicate JSON key staged an event: %v", err)
		}
	}
	// Separate objects may reuse their own field names.
	valid := Event{Type: codec.Type, SchemaVersion: codec.SchemaVersion, Payload: json.RawMessage(`{"data":[{"a":1},{"a":2}]}`)}
	if err := root.Record(valid); err != nil {
		t.Fatal(err)
	}
	if state, err := root.State(); state != 3 || err != nil {
		t.Fatalf("valid repeated fields in separate objects: state=%v err=%v", state, err)
	}
}

func TestESGO01j_RejectMissingCodecAndMarshalFailure(t *testing.T) {
	codec := TypedEventCodec[typedMembershipInvited]{Type: "Invalid", SchemaVersion: 0}
	if _, err := codec.Encode(typedMembershipInvited{Role: "reader"}); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("invalid codec encoded: %v", err)
	}
	if err := codec.Register(NewRegistry()); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("invalid codec registered: %v", err)
	}
	if _, err := TypedAggregateReducer(codec, func(*typedMembershipState, typedMembershipInvited) error { return nil }); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("invalid codec handler accepted: %v", err)
	}
	if _, err := TypedAggregateReducer(fixtureTypedCodec(), (func(*typedMembershipState, typedMembershipInvited) error)(nil)); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("nil typed handler accepted: %v", err)
	}
	badJSON := TypedEventCodec[chan int]{
		Type: "BadJSON", SchemaVersion: 1,
		Validate: func(chan int) error { return nil },
	}
	if _, err := badJSON.Encode(make(chan int)); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("unsupported JSON payload marshaled: %v", err)
	}
}

// The cheap guard is only a sufficient condition for skipping the original
// token walk. Keep its accept/reject behavior for arbitrary valid JSON,
// including escaped keys, nested objects, arrays and colons inside strings.
func FuzzTypedCodecDuplicateGuardParity(f *testing.F) {
	for _, input := range []string{
		`{"name":"fixed"}`,
		`{"name":"with:colon"}`,
		`{"name":{}}`,
		`{"name":1,"name":2}`,
		`{"name":1,"\u006eame":2}`,
		`{"outer":[{"x":1,"x":2}]}`,
		`[{"x":1},{"x":2}]`,
		`{"x":1,"y":2}`,
		`{"x":"{foo:bar"}`,
		`"{foo:bar"`,
		`{}`, `[]`, `null`, `{"x":`,
	} {
		f.Add([]byte(input))
	}
	f.Fuzz(func(t *testing.T, input []byte) {
		codec := TypedEventCodec[json.RawMessage]{
			Type: "DuplicateGuardParity", SchemaVersion: 1,
			Validate: func(json.RawMessage) error { return nil },
		}
		wantValid := json.Valid(input) && !bytes.Equal(bytes.TrimSpace(input), []byte("null"))
		if wantValid && bytes.IndexByte(input, '{') >= 0 {
			keys := json.NewDecoder(bytes.NewReader(input))
			keys.UseNumber()
			wantValid = hasUniqueJSONKeys(keys)
		}
		got, err := codec.DecodePayload(input)
		if wantValid {
			if err != nil || !bytes.Equal(got, bytes.TrimSpace(input)) {
				t.Fatal("valid input changed by duplicate guard")
			}
		} else if !errors.Is(err, ErrInvalidEvent) || got != nil {
			t.Fatal("invalid input accepted or returned a partial value")
		}
	})
}

func BenchmarkTypedCodecSingleFieldDecode(b *testing.B) {
	codec := fixtureTypedCodec()
	payload := json.RawMessage(`{"role":"reader"}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got, err := codec.DecodePayload(payload); err != nil || got.Role != "reader" {
			b.Fatal("single-field decode failed")
		}
	}
}
