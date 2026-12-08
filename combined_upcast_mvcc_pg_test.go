package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Integration regression: #169 nonblocking page and #162 pinned upcaster run together.
// A same-stream writer must commit while a v1-to-v2 projection is in progress.
func TestESGOCombined_UpcastPageDoesNotBlockSameStreamWriter(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("combined-upcast-nonblocking-writer")
	original := commitFixture(t, pool, key, 0, "combined-upcast-invite", invite("reader"))[0]
	store, upcasters := fixtureHandlerUpcasters(t, true)
	if err := upcasters.SetCurrent("MembershipActivated", 1); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{}, 1)
	reducerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	p := Projector{
		Name: "combined-upcast-nonblocking", Generation: 1,
		AggregateType: key.AggregateType, Store: store, Upcasters: upcasters,
		Apply: func(c context.Context, tx pgx.Tx, gotKey AggregateKey, events []EventEnvelope) error {
			if gotKey != key || len(events) != 1 || events[0].SchemaVersion != 2 {
				return fmt.Errorf("expected one matching upcast v2 event, got %d", len(events))
			}
			var decoded struct {
				Role string `json:"role"`
			}
			if err := json.Unmarshal(events[0].Payload, &decoded); err != nil {
				return err
			}
			if decoded.Role != "current-reader" || events[0].EventID != original.EventID {
				return fmt.Errorf("wrong upcast payload or immutable identity")
			}
			if err := projectMembership(c, tx, gotKey, events); err != nil {
				return err
			}
			entered <- struct{}{}
			<-c.Done()
			return c.Err()
		},
	}
	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	go func() { n, err := p.ProjectStreamPage(reducerCtx, pool, key, 1); done <- result{n, err} }()
	select {
	case <-entered:
	case <-time.After(4 * time.Second):
		cancel()
		t.Fatal("combined projector did not enter stalled reducer")
	}
	if err := appendWithDeadline(pool, key, 1, "combined-upcast-activate", Event{
		Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage(`{}`),
	}); err != nil {
		cancel()
		t.Fatalf("reader blocked authoritative same-stream append: %v", err)
	}
	cancel()
	select {
	case got := <-done:
		if got.n != 0 || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("cancelled upcast page committed partial checkpoint: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled combined projector did not return")
	}
	var checkpoints, views int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_checkpoints").Scan(&checkpoints); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_test_member_view").Scan(&views); err != nil {
		t.Fatal(err)
	}
	if checkpoints != 0 || views != 0 {
		t.Fatalf("cancel left partial projection: checkpoint=%d views=%d", checkpoints, views)
	}

	// A fresh transaction observes both committed events, upcasts v1 to v2,
	// applies them in order, and advances the checkpoint atomically.
	p.Apply = func(c context.Context, tx pgx.Tx, gotKey AggregateKey, events []EventEnvelope) error {
		if len(events) != 2 || events[0].SchemaVersion != 2 || events[1].Type != "MembershipActivated" {
			return fmt.Errorf("retry lost new commit or historical upcast: %d events", len(events))
		}
		var decoded struct {
			Role string `json:"role"`
		}
		if err := json.Unmarshal(events[0].Payload, &decoded); err != nil {
			return err
		}
		if decoded.Role != "current-reader" || events[0].EventID != original.EventID {
			return fmt.Errorf("retried upcast lost identity")
		}
		return projectMembership(c, tx, gotKey, events)
	}
	if n, err := p.ProjectStreamPage(ctx, pool, key, 2); err != nil || n != 2 {
		t.Fatalf("recovery page failed: n=%d err=%v", n, err)
	}
	_, sourceCount, outbox, cp := state(t, pool, key)
	if cp != 2 || sourceCount != 2 || outbox != 2 {
		t.Fatalf("replay/source mismatch: cp=%d events=%d outbox=%d", cp, sourceCount, outbox)
	}
	var storedSchema int
	if err := pool.QueryRow(ctx, "SELECT event_schema_version FROM es_stored_events WHERE event_id=$1", original.EventID).Scan(&storedSchema); err != nil {
		t.Fatal(err)
	}
	if storedSchema != 1 {
		t.Fatalf("upcaster rewrote immutable stored schema: %d", storedSchema)
	}
}
