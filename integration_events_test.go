package eventsourcing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
)

func integrationSource(id int64) EventEnvelope {
	return EventEnvelope{EventID: id, Key: AggregateKey{OrganizationID: "org"}, Payload: json.RawMessage(`{"x":1}`)}
}

func integrationPayload(size int) json.RawMessage {
	return append(bytes.Repeat([]byte(" "), size-2), '{', '}')
}

func TestIntegrationMappingCopiesAndOrder(t *testing.T) {
	source := []EventEnvelope{integrationSource(7), integrationSource(8), integrationSource(9)}
	scratch := json.RawMessage(`{"x":1}`)
	mapping := IntegrationMapping{ProducerContext: "producer", Map: func(e EventEnvelope) ([]IntegrationEvent, error) {
		e.Payload[0] = '['
		scratch[5] = byte('0' + e.EventID - 6)
		if e.EventID == 7 {
			return nil, nil
		}
		return []IntegrationEvent{{Type: "public", SchemaVersion: 1, Payload: scratch}, {Type: "public", SchemaVersion: 2, Payload: scratch}}, nil
	}}
	messages, err := mapIntegrationEvents(context.Background(), source, mapping)
	if err != nil || len(messages) != 4 {
		t.Fatalf("mapping: %d %v", len(messages), err)
	}
	for i, m := range messages {
		if m.SourceEventID != int64(8+i/2) || m.Ordinal != i%2 || m.SchemaVersion != i%2+1 || m.ProducerContext != "producer" || m.OrganizationID != "org" || m.Payload[5] != byte('2'+i/2) {
			t.Fatal("identity/order/payload")
		}
	}
	messages[0].Payload[5] = '9'
	scratch[5] = '0'
	if messages[1].Payload[5] != '2' || messages[2].Payload[5] != '3' {
		t.Fatal("mapped output aliases")
	}
	for _, e := range source {
		if string(e.Payload) != `{"x":1}` {
			t.Fatal("mapper mutated source")
		}
	}
}

func TestIntegrationMappingBounds(t *testing.T) {
	valid := IntegrationEvent{Type: "public", SchemaVersion: 1, Payload: json.RawMessage("{}")}
	invalid := []IntegrationEvent{
		{Type: "", SchemaVersion: 1, Payload: valid.Payload},
		{Type: strings.Repeat("é", 65), SchemaVersion: 1, Payload: valid.Payload},
		{Type: "a\x00b", SchemaVersion: 1, Payload: valid.Payload},
		{Type: string([]byte{0xff}), SchemaVersion: 1, Payload: valid.Payload},
		{Type: "public", SchemaVersion: 0, Payload: valid.Payload},
		{Type: "public", SchemaVersion: 1, Payload: nil},
		{Type: "public", SchemaVersion: 1, Payload: json.RawMessage("{")},
		{Type: "public", SchemaVersion: 1, Payload: json.RawMessage{'"', 0xff, '"'}},
		{Type: "public", SchemaVersion: 1, Payload: integrationPayload(maxIntegrationPayloadBytes + 1)},
	}
	tooHigh := int64(math.MaxInt32) + 1
	if int64(int(tooHigh)) == tooHigh {
		invalid = append(invalid, IntegrationEvent{Type: "public", SchemaVersion: int(tooHigh), Payload: valid.Payload})
	}
	for i, item := range invalid {
		mapping := IntegrationMapping{ProducerContext: "ctx", Map: func(EventEnvelope) ([]IntegrationEvent, error) {
			return []IntegrationEvent{item}, nil
		}}
		if got, err := mapIntegrationEvents(context.Background(), []EventEnvelope{integrationSource(1)}, mapping); got != nil || !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid message %d accepted", i)
		}
	}
	for _, tc := range []struct {
		sources int
		per     int
		size    int
		ok      bool
	}{
		{1, 64, 2, true}, {1, 65, 2, false},
		{4, 64, 2, true}, {5, 64, 2, false},
		{1, 16, maxIntegrationPayloadBytes, true}, {1, 17, maxIntegrationPayloadBytes, false},
		{1, 1, maxIntegrationPayloadBytes, true},
	} {
		sources := make([]EventEnvelope, tc.sources)
		for i := range sources {
			sources[i] = integrationSource(int64(i + 1))
		}
		mapping := IntegrationMapping{ProducerContext: "ctx", Map: func(EventEnvelope) ([]IntegrationEvent, error) {
			m := make([]IntegrationEvent, tc.per)
			for i := range m {
				m[i] = IntegrationEvent{Type: strings.Repeat("é", 64), SchemaVersion: math.MaxInt32, Payload: integrationPayload(tc.size)}
			}
			return m, nil
		}}
		got, err := mapIntegrationEvents(context.Background(), sources, mapping)
		if tc.ok {
			if err != nil || len(got) != tc.sources*tc.per {
				t.Fatalf("valid limit: %+v: %v", tc, err)
			}
		} else if got != nil || !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid limit: %+v", tc)
		}
	}
	for _, name := range []string{"", strings.Repeat("x", 129), "a\x00", string([]byte{0xff})} {
		if validIntegrationName(name) {
			t.Fatal("invalid producer context")
		}
	}
	if !validIntegrationName(strings.Repeat("é", 64)) {
		t.Fatal("valid byte boundary")
	}
}

func TestIntegrationMappingErrorAndCancellation(t *testing.T) {
	source := []EventEnvelope{integrationSource(1), integrationSource(2)}
	secret := errors.New("private callback error")
	mapping := IntegrationMapping{ProducerContext: "ctx", Map: func(e EventEnvelope) ([]IntegrationEvent, error) {
		if e.EventID == 2 {
			return nil, secret
		}
		return []IntegrationEvent{{Type: "public", SchemaVersion: 1, Payload: json.RawMessage("{}")}}, nil
	}}
	if got, err := mapIntegrationEvents(context.Background(), source, mapping); got != nil || err != ErrInvalidEvent || errors.Is(err, secret) {
		t.Fatal("callback error leaked or partial result")
	}
	c, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	mapping.Map = func(EventEnvelope) ([]IntegrationEvent, error) {
		calls++
		cancel()
		return nil, nil
	}
	if got, err := mapIntegrationEvents(c, source, mapping); got != nil || !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatal("cancellation not observed between callbacks")
	}
}
