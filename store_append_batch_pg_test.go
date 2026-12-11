package eventsourcing

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type appendCountingTx struct {
	pgx.Tx
	calls int
}

func (tx *appendCountingTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tx.calls++
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx *appendCountingTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	tx.calls++
	return tx.Tx.Query(ctx, sql, args...)
}

func (tx *appendCountingTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	tx.calls++
	return tx.Tx.QueryRow(ctx, sql, args...)
}

func TestStoreAppendBatchesPreserveOrderingAndOutbox(t *testing.T) {
	pool := poolForTest(t)
	registry := NewRegistry()
	types := []string{"BatchAdded", "BatchChanged"}
	for i, eventType := range types {
		if err := registry.Register(eventType, i+1, func(json.RawMessage) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	store := Store{Registry: registry}
	keyA := fixtureKey("append-batch-a")
	keyB := fixtureKey("append-batch-b")
	meta := EventMetadata{
		CommitID: "append-batch-commit", CommandID: "append-batch-command", ActorID: "append-batch-actor",
		CorrelationID: "append-batch-correlation", CausationID: "append-batch-cause",
	}
	event := func(sequence int) Event {
		index := sequence % len(types)
		return Event{
			Type:          types[index],
			SchemaVersion: index + 1,
			Payload:       fmt.Appendf(nil, `{"long_key":1e2,"i":%d}`, sequence),
		}
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)

	appendEvents := func(key AggregateKey, expected ExpectedVersion, firstOrdinal int, events []Event, calls int) []EventEnvelope {
		t.Helper()
		counted := &appendCountingTx{Tx: tx}
		stored, err := store.AppendWithinTx(ctx, counted, key, expected, meta, events)
		if err != nil {
			t.Fatal(err)
		}
		if counted.calls != calls || len(stored) != len(events) {
			t.Fatalf("append %d events: got %d envelopes in %d SQL calls, want %d SQL calls", len(events), len(stored), counted.calls, calls)
		}
		for i, got := range stored {
			input := events[i]
			want := EventEnvelope{
				EventID: got.EventID, Key: key, StreamVersion: int64(expected) + int64(i) + 1,
				Type: input.Type, SchemaVersion: input.SchemaVersion, Payload: input.Payload,
				CommitID: meta.CommitID, Ordinal: firstOrdinal + i, CommandID: meta.CommandID,
				ActorID: meta.ActorID, CorrelationID: meta.CorrelationID, CausationID: meta.CausationID,
				ServerOccurredAt: got.ServerOccurredAt,
			}
			if got.EventID <= 0 || got.ServerOccurredAt.IsZero() || !reflect.DeepEqual(got, want) {
				t.Fatalf("returned envelope %d: got %+v, want %+v", i, got, want)
			}
			if &got.Payload[0] == &input.Payload[0] {
				t.Fatalf("returned envelope %d aliases the input payload", i)
			}
		}
		return stored
	}

	firstA := appendEvents(keyA, 0, 0, []Event{event(0)}, 6)
	firstB := appendEvents(keyB, 0, 1, []Event{event(1)}, 6)
	// The small input crosses the 256-row chunk boundary while remaining
	// below the chunk byte budget. Each chunk needs an event and an outbox
	// INSERT in addition to the four fixed statements for this append.
	batch := make([]Event, 257)
	for i := range batch {
		batch[i] = event(i + 2)
	}
	storedB := append(firstB, appendEvents(keyB, 1, 2, batch, 8)...)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	read, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback(ctx)
	checkStream := func(key AggregateKey, stored []EventEnvelope) {
		t.Helper()
		loaded, err := store.LoadStreamWithinTx(ctx, read, key, 0)
		if err != nil || len(loaded) != len(stored) {
			t.Fatalf("load %s: got %d events, want %d, err=%v", key.AggregateID, len(loaded), len(stored), err)
		}
		for i, got := range loaded {
			want := stored[i]
			want.Payload = fmt.Appendf(nil, `{"i": %d, "long_key": 100}`, want.Ordinal)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("persisted envelope %d: got %+v, want %+v", i, got, want)
			}
		}
	}
	checkStream(keyA, firstA)
	checkStream(keyB, storedB)

	var events, outbox int
	if err := read.QueryRow(ctx, `SELECT count(*), count(o.event_id)
FROM es_stored_events e
LEFT JOIN es_outbox o ON o.event_id=e.event_id
WHERE e.commit_id=$1`, meta.CommitID).Scan(&events, &outbox); err != nil {
		t.Fatal(err)
	}
	if want := len(firstA) + len(storedB); events != want || outbox != want {
		t.Fatalf("commit has %d events and %d matching outbox rows, want %d of each", events, outbox, want)
	}
}
