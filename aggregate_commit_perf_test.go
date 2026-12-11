package eventsourcing

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
)

func pendingCommitFixture(t testing.TB, count int, payload string) (*AggregateRoot[int], []EventEnvelope) {
	t.Helper()
	key := AggregateKey{OrganizationID: "org", AggregateType: "aggregate", AggregateID: "stream"}
	registry := NewRegistry()
	if err := registry.Register("Changed", 1, func(json.RawMessage) error { return nil }); err != nil {
		t.Fatal(err)
	}
	root, err := NewAggregateRoot(key, 0, func(state int) (int, error) { return state, nil }, registry)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(AggregatePartial[int]{Name: "counter", Handlers: map[EventSignature]AggregateReducer[int]{
		{Type: "Changed", SchemaVersion: 1}: func(state *int, _ json.RawMessage) error {
			*state++
			return nil
		},
	}}); err != nil {
		t.Fatal(err)
	}
	event := Event{Type: "Changed", SchemaVersion: 1, Payload: json.RawMessage(payload)}
	stored := make([]EventEnvelope, count)
	for i := range stored {
		if err := root.Record(event); err != nil {
			t.Fatal(err)
		}
		stored[i] = envelope(key, int64(i+1), event)
	}
	return root, stored
}

const (
	commitPayload       = `{"n":1e2,"name":"A","duplicate":1,"duplicate":2}`
	spacedCommitPayload = `{ "n" : 1e2, "name" : "A", "duplicate":1, "duplicate": 2 }`
)

func TestAcceptCommittedKeepsCompactPayloadContract(t *testing.T) {
	for _, tc := range []struct {
		name, lastPayload string
		want              error
	}{
		{"identical", commitPayload, nil},
		{"whitespace", spacedCommitPayload, nil},
		{"number spelling", `{"n":100,"name":"A","duplicate":1,"duplicate":2}`, ErrCommitMismatch},
		{"key order", `{"name":"A","n":1e2,"duplicate":1,"duplicate":2}`, ErrCommitMismatch},
		{"escape spelling", `{"n":1e2,"name":"\u0041","duplicate":1,"duplicate":2}`, ErrCommitMismatch},
		{"duplicate removed", `{"n":1e2,"name":"A","duplicate":2}`, ErrCommitMismatch},
		{"invalid", `{"n":`, ErrCommitMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, stored := pendingCommitFixture(t, 2, commitPayload)
			stored[1].Payload = json.RawMessage(tc.lastPayload)
			if err := root.AcceptCommitted(stored); !errors.Is(err, tc.want) {
				t.Fatalf("accept returned %v, want %v", err, tc.want)
			}
			if tc.want != nil {
				pending := root.PendingEvents()
				if root.Version() != 0 || len(pending) != 2 || string(pending[1].Payload) != commitPayload {
					t.Fatal("mismatch changed version or pending batch")
				}
				return
			}
			if root.Version() != 2 || len(root.PendingEvents()) != 0 {
				t.Fatal("accept did not promote whole batch")
			}
		})
	}
}

func TestAcceptCommittedRejectsIdenticalInvalidPayloads(t *testing.T) {
	root, stored := pendingCommitFixture(t, 1, commitPayload)
	// Simulate a broken internal invariant. The public Record method rejects this input.
	root.pending[0].Payload = json.RawMessage(`{"n":`)
	stored[0].Payload = root.pending[0].Payload
	if err := root.AcceptCommitted(stored); !errors.Is(err, ErrCommitMismatch) || root.Version() != 0 {
		t.Fatalf("invalid payload was acknowledged, version %d, error %v", root.Version(), err)
	}
}

func BenchmarkAcceptCommitted(b *testing.B) {
	for _, count := range []int{1, 32} {
		for _, variant := range []struct{ name, storedPayload string }{
			{"ExactBytes", commitPayload},
			{"Whitespace", spacedCommitPayload},
		} {
			b.Run(fmt.Sprintf("%s/N%d", variant.name, count), func(b *testing.B) {
				root, stored := pendingCommitFixture(b, count, commitPayload)
				for i := range stored {
					stored[i].Payload = json.RawMessage(variant.storedPayload)
				}
				b.ReportAllocs()
				for b.Loop() {
					// AcceptCommitted replaces fields without mutating shared
					// fixtures. The aggregate state is an integer.
					pending := *root
					if err := pending.AcceptCommitted(stored); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
