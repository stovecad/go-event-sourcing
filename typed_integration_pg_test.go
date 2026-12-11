package eventsourcing

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestTypedAliasAppendAndLegacyJSONBReplay(t *testing.T) {
	pool := poolForTest(t)
	codec := fixtureTypedCodec()
	legacyRegistry := NewRegistry()
	// This was the complete typed registration before the write-only check.
	if err := legacyRegistry.Register(codec.Type, codec.SchemaVersion, func(payload json.RawMessage) error {
		_, err := codec.DecodePayload(payload)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	registry := NewRegistry()
	if err := codec.Register(registry); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, payload, recorded string
	}{
		{"reordered", `{"role":"reader","Role":"writer"}`, "writer"},
		{"already-ordered", `{"Role":"writer","role":"reader"}`, "reader"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, current := range []bool{false, true} {
				selected := legacyRegistry
				key := fixtureKey("typed-alias-" + tc.name + "-legacy")
				if current {
					selected = registry
					key = fixtureKey("typed-alias-" + tc.name + "-current")
				}
				root := fixtureTypedRootForKey(t, selected, key)
				event := Event{Type: codec.Type, SchemaVersion: codec.SchemaVersion, Payload: json.RawMessage(tc.payload)}
				if err := root.Record(event); err != nil {
					t.Fatal(err)
				}
				state, err := root.State()
				if err != nil || state.Role != tc.recorded {
					t.Fatalf("unexpected working state: %+v, %v", state, err)
				}
				tx, err := pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(ctx)
				store := Store{Registry: selected}
				meta := EventMetadata{CommitID: key.AggregateID, CommandID: key.AggregateID, ActorID: "actor"}
				envelopes, err := AppendAggregatePendingWithinTx(ctx, tx, store, root, meta)
				if current && tc.recorded != "reader" {
					if err != ErrInvalidEvent || len(envelopes) != 0 {
						t.Fatalf("divergent typed write returned %v (envelopes %d)", err, len(envelopes))
					}
					if err := tx.Rollback(ctx); err != nil {
						t.Fatal(err)
					}
					if err := root.DiscardPending(); err != nil {
						t.Fatal(err)
					}
					state, err := root.State()
					if err != nil || root.Version() != 0 || state.Role != "" {
						t.Fatalf("discarded command has state %+v, version %d, error %v", state, root.Version(), err)
					}
					var stored int
					err = pool.QueryRow(ctx, `SELECT count(*) FROM es_stored_events WHERE aggregate_id = $1`, key.AggregateID).Scan(&stored)
					if err != nil || stored != 0 {
						t.Fatalf("rejected append stored history: count %d, error %v", stored, err)
					}
					return
				}
				if err != nil || len(envelopes) != 1 || string(envelopes[0].Payload) != tc.payload {
					t.Fatalf("append did not preserve original envelope: count %d, error %v", len(envelopes), err)
				}
				if err := tx.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				if err := root.AcceptCommitted(envelopes); err != nil {
					t.Fatal(err)
				}
				accepted, err := root.State()
				if err != nil || accepted.Role != tc.recorded || root.Version() != 1 {
					t.Fatalf("unexpected accepted state: %+v, version %d, err %v", accepted, root.Version(), err)
				}
				readTx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
				if err != nil {
					t.Fatal(err)
				}
				defer readTx.Rollback(ctx)
				store.Registry = registry
				history, err := store.LoadStreamPageWithinTx(ctx, readTx, key, 0, 2)
				const normalized = `{"Role": "writer", "role": "reader"}`
				if err != nil || len(history) != 1 || string(history[0].Payload) != normalized {
					t.Fatalf("unexpected durable JSONB: %+v, %v", history, err)
				}
				fresh := fixtureTypedRootForKey(t, registry, key)
				if err := fresh.Rehydrate(history); err != nil {
					t.Fatal(err)
				}
				if replayed, err := fresh.State(); err != nil || replayed.Role != "reader" || fresh.Version() != 1 {
					t.Fatalf("durable replay differs: %+v, version %d, error %v", replayed, fresh.Version(), err)
				}
			}
		})
	}
}

func TestTypedAppendJSONBParityIncludesNestedUnicodeAndMaps(t *testing.T) {
	pool := poolForTest(t)
	type bag struct {
		Items []struct{ TypedAliasEmbedded } `json:"items"`
		Roles map[string]string              `json:"roles"`
	}
	codec := TypedEventCodec[bag]{
		Type: "AliasBag", SchemaVersion: 1, Validate: func(bag) error { return nil },
	}
	store := Store{Registry: NewRegistry()}
	if err := codec.Register(store.Registry); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, payload string
		wantError     error
	}{
		{"nested-unicode", `{"items":[{"\u212a":"reader","k":"writer"}]}`, ErrInvalidEvent},
		{"distinct-map-keys", `{"roles":{"role":"reader","Role":"writer"}}`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := fixtureKey(tc.name)
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			ev := Event{Type: codec.Type, SchemaVersion: codec.SchemaVersion, Payload: json.RawMessage(tc.payload)}
			meta := EventMetadata{CommitID: tc.name, CommandID: tc.name, ActorID: "actor"}
			envelopes, err := store.AppendWithinTx(ctx, tx, key, 0, meta, []Event{ev})
			if err != tc.wantError {
				t.Fatalf("append error %v, want %v", err, tc.wantError)
			}
			if tc.wantError != nil {
				if len(envelopes) != 0 {
					t.Fatal("rejected write returned envelopes")
				}
				return
			}
			if len(envelopes) != 1 || string(envelopes[0].Payload) != tc.payload {
				t.Fatal("append returned a changed envelope")
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			read, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
			if err != nil {
				t.Fatal(err)
			}
			defer read.Rollback(ctx)
			history, err := store.LoadStreamPageWithinTx(ctx, read, key, 0, 2)
			if err != nil || len(history) != 1 {
				t.Fatalf("unexpected JSONB history length %d and error %v", len(history), err)
			}
			decoded, err := codec.DecodeEnvelope(history[0])
			if err != nil || len(decoded.Roles) != 2 || decoded.Roles["role"] != "reader" || decoded.Roles["Role"] != "writer" {
				t.Fatalf("unexpected persisted map keys: %+v, %v", decoded, err)
			}
		})
	}
}

func TestESGO01j_TypedAggregateAppendInCallerOwnedTransaction(t *testing.T) {
	pool := poolForTest(t)
	registry := NewRegistry()
	codec := fixtureTypedCodec()
	if err := codec.Register(registry); err != nil {
		t.Fatal(err)
	}
	root := fixtureTypedRoot(t, registry)
	store := Store{Registry: registry}
	key := root.Key()
	encoded, err := codec.Encode(typedMembershipInvited{Role: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.Record(encoded); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	meta := EventMetadata{
		CommitID: "typed-commit-1", CommandID: "typed-command-1",
		ActorID: "trusted-actor-1", CorrelationID: "typed-correlation",
	}
	stored, err := AppendAggregatePendingWithinTx(ctx, tx, store, root, meta)
	if err != nil || len(stored) != 1 || stored[0].Key != key ||
		stored[0].StreamVersion != 1 || stored[0].CommandID != meta.CommandID {
		t.Fatalf("typed append failed: %+v err=%v", stored, err)
	}
	// Append does not falsely acknowledge an uncommitted SQL transaction.
	if root.Version() != 0 || len(root.PendingEvents()) != 1 {
		t.Fatal("append adapter accepted root before SQL COMMIT")
	}
	receipt := Receipt{
		Key: key, CommandID: meta.CommandID, ActorID: meta.ActorID,
		CanonicalDigest: "typed-digest-1", OriginalExpectedVersion: 0,
		Outcome: json.RawMessage(`{"ok":true}`),
	}
	if err := store.InsertReceiptWithinTx(ctx, tx, receipt); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := root.AcceptCommitted(stored); err != nil {
		t.Fatal(err)
	}
	if root.Version() != 1 || len(root.PendingEvents()) != 0 {
		t.Fatal("committed aggregate not acknowledged")
	}
	// The canonical source reader supports an actual READ ONLY transaction.
	readTx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer readTx.Rollback(ctx)
	history, err := store.LoadStreamPageWithinTx(ctx, readTx, key, 0, 10)
	if err != nil || len(history) != 1 || history[0].ActorID != meta.ActorID ||
		history[0].CorrelationID != meta.CorrelationID {
		t.Fatalf("stored history mismatch: %+v err=%v", history, err)
	}
	typed, err := codec.DecodeEnvelope(history[0])
	if err != nil || typed.Role != "reader" {
		t.Fatalf("typed persisted envelope failed decode: %+v err=%v", typed, err)
	}
	var outbox, receipts int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_receipts").Scan(&receipts); err != nil {
		t.Fatal(err)
	}
	if outbox != 1 || receipts != 1 {
		t.Fatalf("append/receipt not atomic as expected: outbox=%d receipt=%d", outbox, receipts)
	}
}

func TestESGO01j_FailedReceiptRollsBackEventsAndPendingCanDiscard(t *testing.T) {
	pool := poolForTest(t)
	registry := NewRegistry()
	codec := fixtureTypedCodec()
	if err := codec.Register(registry); err != nil {
		t.Fatal(err)
	}
	root := fixtureTypedRoot(t, registry)
	store := Store{Registry: registry}
	key := root.Key()
	encoded, err := codec.Encode(typedMembershipInvited{Role: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.Record(encoded); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := AppendAggregatePendingWithinTx(ctx, tx, store, root,
		EventMetadata{CommitID: "typed-first", CommandID: "typed-cmd-dup", ActorID: "actor"})
	if err != nil {
		t.Fatal(err)
	}
	receipt := Receipt{
		Key: key, CommandID: "typed-cmd-dup", ActorID: "actor",
		CanonicalDigest: "digest", OriginalExpectedVersion: 0,
		Outcome: json.RawMessage(`{"ok":true}`),
	}
	if err := store.InsertReceiptWithinTx(ctx, tx, receipt); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := root.AcceptCommitted(stored); err != nil {
		t.Fatal(err)
	}

	encoded, err = codec.Encode(typedMembershipInvited{Role: "editor"})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.Record(encoded); err != nil {
		t.Fatal(err)
	}
	tx2, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AppendAggregatePendingWithinTx(ctx, tx2, store, root,
		EventMetadata{CommitID: "typed-second-rollback", CommandID: "typed-cmd-new", ActorID: "actor"}); err != nil {
		t.Fatal(err)
	}
	// Duplicate command receipt makes this caller-owned transaction fail.
	if err := store.InsertReceiptWithinTx(ctx, tx2, receipt); err == nil {
		t.Fatal("duplicate receipt did not reject transaction")
	}
	if err := tx2.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if root.Version() != 1 || len(root.PendingEvents()) != 1 {
		t.Fatal("failed SQL transaction incorrectly modified pending aggregate")
	}
	if err := root.DiscardPending(); err != nil {
		t.Fatal(err)
	}
	snapshot, err := root.State()
	if err != nil || snapshot.Role != "reader" || snapshot.Count != 1 || root.Version() != 1 {
		t.Fatalf("failed receipt left wrong aggregate state: %+v err=%v", snapshot, err)
	}
	var events, outbox, receipts int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_stored_events").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_receipts").Scan(&receipts); err != nil {
		t.Fatal(err)
	}
	if events != 1 || outbox != 1 || receipts != 1 {
		t.Fatalf("rollback persisted ghost command: events=%d outbox=%d receipts=%d", events, outbox, receipts)
	}
}

func TestESGO01j_CASAndEmptyCommandGuards(t *testing.T) {
	pool := poolForTest(t)
	registry := NewRegistry()
	codec := fixtureTypedCodec()
	if err := codec.Register(registry); err != nil {
		t.Fatal(err)
	}
	store := Store{Registry: registry}
	root := fixtureTypedRoot(t, registry)
	key := root.Key()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := AppendAggregatePendingWithinTx(ctx, tx, store, root, EventMetadata{
		CommitID: "typed-noop", CommandID: "typed-noop-command", ActorID: "actor",
	}); !errors.Is(err, ErrNoPendingEvents) {
		t.Fatalf("empty command appended fake event: %v", err)
	}
	// A no-op receipt is the PLT caller's choice; helper never generates it.
	receipt := Receipt{
		Key: key, CommandID: "typed-noop-command", ActorID: "actor",
		CanonicalDigest: "no-op", OriginalExpectedVersion: 0,
		Outcome: json.RawMessage(`{"no_op":true}`),
	}
	if err := store.InsertReceiptWithinTx(ctx, tx, receipt); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// A concurrent command wins the aggregate CAS.
	commitFixture(t, pool, key, 0, "typed-concurrent", invite("reader"))
	event, err := codec.Encode(typedMembershipInvited{Role: "editor"})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.Record(event); err != nil {
		t.Fatal(err)
	}
	tx2, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = AppendAggregatePendingWithinTx(ctx, tx2, store, root, EventMetadata{
		CommitID: "typed-stale", CommandID: "typed-stale-command", ActorID: "actor",
	})
	if !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale pending aggregate bypassed stream CAS: %v", err)
	}
	if err := tx2.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := root.DiscardPending(); err != nil {
		t.Fatal(err)
	}
	var events, receipts int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_stored_events").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_receipts").Scan(&receipts); err != nil {
		t.Fatal(err)
	}
	if events != 1 || receipts != 1 {
		t.Fatalf("CAS/noop produced ghosts: events=%d receipt=%d", events, receipts)
	}
}

func TestESGO01j_RejectRegistryMismatchAndWrongTransaction(t *testing.T) {
	pool := poolForTest(t)
	registry := NewRegistry()
	if err := fixtureTypedCodec().Register(registry); err != nil {
		t.Fatal(err)
	}
	root := fixtureTypedRoot(t, registry)
	event, err := fixtureTypedCodec().Encode(typedMembershipInvited{Role: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	if err := root.Record(event); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	meta := EventMetadata{CommitID: "typed-validation", CommandID: "typed-validation-cmd", ActorID: "actor"}
	if _, err := AppendAggregatePendingWithinTx(ctx, tx, Store{Registry: NewRegistry()}, root, meta); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("mismatched registry pointer accepted: %v", err)
	}
	if _, err := AppendAggregatePendingWithinTx(ctx, nil, Store{Registry: registry}, root, meta); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("nil tx accepted: %v", err)
	}
	if _, err := AppendAggregatePendingWithinTx(ctx, tx, Store{Registry: registry},
		(*AggregateRoot[typedMembershipState])(nil), meta); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("nil root accepted: %v", err)
	}
	var events int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_stored_events").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if events != 0 {
		t.Fatalf("rejected append leaked events: %d", events)
	}
}
