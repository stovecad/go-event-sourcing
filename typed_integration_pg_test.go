package eventsourcing

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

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
