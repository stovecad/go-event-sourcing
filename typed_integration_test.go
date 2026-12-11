package eventsourcing

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"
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
	return fixtureTypedRootForKey(t, registry, fixtureKey("typed-adapter"))
}

func fixtureTypedRootForKey(t *testing.T, registry *Registry, key AggregateKey) *AggregateRoot[typedMembershipState] {
	t.Helper()
	root, err := NewAggregateRoot(key, typedMembershipState{},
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

type TypedAliasEmbedded struct {
	Key string `json:"k"`
}

type typedAliasCustom struct {
	Value typedMembershipInvited
}

func (c *typedAliasCustom) UnmarshalJSON(data []byte) error {
	return json.Unmarshal(data, &c.Value)
}

func (c typedAliasCustom) MarshalJSON() ([]byte, error) {
	return []byte(`{"role":"reader","Role":"writer"}`), nil
}

func TestTypedAppendChecksOrderWithoutChangingLegacyDecoding(t *testing.T) {
	t.Run("escaped nested Unicode embedded field", func(t *testing.T) {
		type payload struct {
			Items []struct{ TypedAliasEmbedded } `json:"items"`
		}
		codec := TypedEventCodec[payload]{"Unicode", 1, func(payload) error { return nil }}
		assertTypedAppendParity(t, codec,
			`{"items":[{"\u212a":"reader","k":"writer"}]}`,
			`{"items": [{"k": "writer", "K": "reader"}]}`, true)
	})
	t.Run("case-sensitive map keys", func(t *testing.T) {
		type payload struct {
			Roles map[string]typedMembershipInvited `json:"roles"`
		}
		codec := TypedEventCodec[payload]{"Map", 1, func(value payload) error {
			if value.Roles["role"].Role != "reader" || value.Roles["Role"].Role != "writer" {
				return ErrInvalidEvent
			}
			return nil
		}}
		assertTypedAppendParity(t, codec,
			`{"roles":{"role":{"role":"reader"},"Role":{"role":"writer"}}}`,
			`{"roles": {"Role": {"role": "writer"}, "role": {"role": "reader"}}}`, false)
	})
	t.Run("distinct exact struct fields", func(t *testing.T) {
		type payload struct {
			Lower int `json:"role"`
			Upper int `json:"Role"`
		}
		codec := TypedEventCodec[payload]{"Distinct", 1, func(payload) error { return nil }}
		assertTypedAppendParity(t, codec, `{"role":1,"Role":2}`, `{"Role": 2, "role": 1}`, false)
	})
	t.Run("signed zero", func(t *testing.T) {
		type payload struct {
			Role float64 `json:"role"`
		}
		codec := TypedEventCodec[payload]{"SignedZero", 1, func(payload) error { return nil }}
		assertTypedAppendParity(t, codec, `{"role":0.0,"Role":-0.0}`, `{"Role": 0.0, "role": 0.0}`, true)
	})
	t.Run("custom marshaler and unmarshaler", func(t *testing.T) {
		codec := TypedEventCodec[typedAliasCustom]{"Custom", 1, func(typedAliasCustom) error { return nil }}
		event, err := codec.Encode(typedAliasCustom{})
		if err != nil {
			t.Fatal(err)
		}
		assertTypedAppendParity(t, codec, string(event.Payload), `{"Role": "writer", "role": "reader"}`, true)
	})
}

func assertTypedAppendParity[T any](t *testing.T, codec TypedEventCodec[T], input, normalized string, wantConflict bool) {
	t.Helper()
	registry := NewRegistry()
	if err := codec.Register(registry); err != nil {
		t.Fatal(err)
	}
	event := Event{Type: codec.Type, SchemaVersion: codec.SchemaVersion, Payload: json.RawMessage(input)}
	if err := registry.Validate(event); err != nil {
		t.Fatalf("legacy validation rejected readable history: %v", err)
	}
	check, err := registry.validateForAppend(event)
	if err != nil || check == nil {
		t.Fatalf("typed append omitted JSONB parity check: %v", err)
	}
	err = check(json.RawMessage(normalized))
	if (wantConflict && err != ErrInvalidEvent) || (!wantConflict && err != nil) {
		t.Fatalf("JSONB parity error %v, want conflict %t", err, wantConflict)
	}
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
		` { "x": [{}, [], {"é":"},:]","漢":[0, true, false, null, -1.23e+05]}], "y": "" } `,
		`{"":{"é":1,"é":2}}`,
		`{"é":1,"é":2}`,
		`{"":0,"":1}`,
		`{"a":1,"b":1,"c":1,"d":1,"e":1,"f":1,"g":1,"h":1,"i":1,"a":2}`,
		"{\"\xff\": 1, \"\xfe\": 2}",
		"{\"�\": 1, \"\xfe\": 2}",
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
			wantValid = hasUniqueJSONKeys(keys, nil)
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

func TestTypedCodecDuplicateGuardNearJSONDepthLimit(t *testing.T) {
	codec := TypedEventCodec[json.RawMessage]{
		Type: "DeepTypedEvent", SchemaVersion: 1,
		Validate: func(json.RawMessage) error { return nil },
	}
	const depth = 9998
	prefix, suffix := strings.Repeat("[", depth), strings.Repeat("]", depth)
	for _, tc := range []struct {
		name, object string
		want         error
	}{
		{"distinct", `{"x":1,"y":2}`, nil},
		{"duplicate", `{"x":1,"x":2}`, ErrInvalidEvent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := json.RawMessage(prefix + tc.object + suffix)
			if !json.Valid(input) {
				t.Fatal("fixture exceeds the JSON nesting limit")
			}
			got, err := codec.DecodePayload(input)
			if err != tc.want || (err == nil && !bytes.Equal(got, input)) {
				t.Fatalf("unexpected result for deep JSON: %v", err)
			}
		})
	}
}

func FuzzTypedCaseFoldParity(f *testing.F) {
	for _, pair := range [][2]string{
		{"role", "Role"}, {"k", "K"}, {"s", "ſ"}, {"Å", "å"}, {"σ", "ς"},
		{"S", "ſ"}, {"role", "roles"}, {"K", "K"}, {"İ", "i"}, {"𐐀", "𐐨"},
	} {
		f.Add(pair[0], pair[1])
	}
	f.Fuzz(func(t *testing.T, left, right string) {
		if !utf8.ValidString(left) || !utf8.ValidString(right) {
			return // The JSON decoder supplies valid UTF-8 object keys.
		}
		got := hasFoldedJSONKeys(map[string]struct{}{left: {}, right: {}})
		if want := left != right && strings.EqualFold(left, right); got != want {
			t.Fatalf("folded collision for %q and %q is %t, want %t", left, right, got, want)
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
