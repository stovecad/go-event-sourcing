package pgtest_test

import (
	"encoding/json"
	"fmt"
	"testing"

	es "github.com/stovecad/go-event-sourcing"
)

// BenchmarkTypedReplayPaths isolates the real codec, registry and four-event
// aggregate replay from connection, SQL and transfer cost. The single-field
// workload has the same event type and bytes as the ordinary OBS replay.
func BenchmarkTypedReplayPaths(b *testing.B) {
	b.Run("SingleCompact", func(b *testing.B) {
		benchmarkTypedReplayPaths(b, codec, []string{
			`{"name":"red"}`, `{"name":"blue"}`, `{"name":"green"}`, `{"name":"yellow"}`,
		})
	})
	b.Run("SingleJSONB", func(b *testing.B) {
		benchmarkTypedReplayPaths(b, codec, []string{
			`{"name": "red"}`, `{"name": "blue"}`, `{"name": "green"}`, `{"name": "yellow"}`,
		})
	})
	type details struct {
		Category string  `json:"category"`
		Aliases  []label `json:"aliases"`
	}
	type detailedLabel struct {
		Name    string  `json:"name"`
		Details details `json:"details"`
	}
	multi := es.TypedEventCodec[detailedLabel]{Type: "DetailedLabelAdded", SchemaVersion: 1, Validate: func(v detailedLabel) error {
		return codec.Validate(label{Name: v.Name})
	}}
	for _, tc := range []struct{ name, layout string }{
		{"MultiCompact", `{"details":{"aliases":[{"name":"sample"}],"category":"fixture"},"name":%q}`},
		{"MultiJSONB", `{"name": %q, "details": {"aliases": [{"name": "sample"}], "category": "fixture"}}`},
		{"MultiEscaped", `{"\u006eame": %q, "details": {"aliases": [{"name": "sample"}], "category": "fixture"}}`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			values := make([]string, 0, 4)
			for _, name := range []string{"red", "blue", "green", "yellow"} {
				values = append(values, fmt.Sprintf(tc.layout, name))
			}
			benchmarkTypedReplayPaths(b, multi, values)
		})
	}
	b.Run("WideObject", func(b *testing.B) {
		wide := es.TypedEventCodec[map[string]int]{Type: "WideEvent", SchemaVersion: 1, Validate: func(map[string]int) error { return nil }}
		const payload = `{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"j":10,"k":11,"l":12}`
		benchmarkTypedReplayPaths(b, wide, []string{payload, payload, payload, payload})
	})
}

func benchmarkTypedReplayPaths[T any](b *testing.B, c es.TypedEventCodec[T], payloads []string) {
	b.Helper()
	registry := es.NewRegistry()
	if err := c.Register(registry); err != nil {
		b.Fatal(err)
	}
	history := make([]es.EventEnvelope, len(payloads))
	for i, raw := range payloads {
		history[i] = es.EventEnvelope{
			Key: key, StreamVersion: int64(i + 1),
			Type: c.Type, SchemaVersion: c.SchemaVersion, Payload: json.RawMessage(raw),
		}
	}
	input := es.Event{Type: c.Type, SchemaVersion: c.SchemaVersion, Payload: history[0].Payload}
	b.Run("DecodePayload", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := c.DecodePayload(input.Payload); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("RegistryValidate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := registry.Validate(input); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ApplyHistory4", func(b *testing.B) {
		root, err := es.NewAggregateRoot(key, 0, func(state int) (int, error) { return state, nil }, registry)
		if err != nil {
			b.Fatal(err)
		}
		reducer, err := es.TypedAggregateReducer(c, func(state *int, _ T) error {
			*state++
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
		if err := root.AddPartial(es.AggregatePartial[int]{
			Name: "count", Handlers: map[es.EventSignature]es.AggregateReducer[int]{c.Signature(): reducer},
		}); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			// Each run starts with the same configured, empty root.
			// State is a value and the configured handlers are read-only.
			fresh := *root
			if err := fresh.ApplyHistory(history); err != nil {
				b.Fatal(err)
			}
		}
	})
}
