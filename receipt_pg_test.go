package eventsourcing

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestReadReceiptWithinTxPostgreSQL(t *testing.T) {
	pool := poolForTest(t)
	store := Store{}
	key := fixtureKey("read-receipt")
	receipt := Receipt{
		Key:                     key,
		CommandID:               "accept",
		ActorID:                 "actor-A",
		CanonicalDigest:         "command-digest",
		OriginalExpectedVersion: 7,
		Outcome:                 json.RawMessage(`{"ok":true}`),
	}
	const canonical = `{"ok": true}`

	write, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer write.Rollback(ctx)
	if err := store.InsertReceiptWithinTx(ctx, write, receipt); err != nil {
		t.Fatal(err)
	}
	nullReceipt := receipt
	nullReceipt.CommandID = "no-op"
	nullReceipt.Outcome = json.RawMessage(`null`)
	if err := store.InsertReceiptWithinTx(ctx, write, nullReceipt); err != nil {
		t.Fatal(err)
	}

	requireReceipt := func(tx pgx.Tx, want Receipt, outcome string) *Receipt {
		t.Helper()
		got, err := store.ReadReceiptWithinTx(ctx, tx, want.Key, want.CommandID, len(outcome))
		if err != nil || got == nil {
			t.Fatalf("read %s: got %+v, err=%v", want.CommandID, got, err)
		}
		if got.Key != want.Key || got.CommandID != want.CommandID || got.ActorID != want.ActorID ||
			got.CanonicalDigest != want.CanonicalDigest || got.OriginalExpectedVersion != want.OriginalExpectedVersion ||
			string(got.Outcome) != outcome {
			t.Fatalf("unexpected receipt: %+v, outcome=%q", got, got.Outcome)
		}
		return got
	}
	requireReceipt(write, receipt, canonical)

	read, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback(ctx)
	if got, err := store.ReadReceiptWithinTx(ctx, read, key, receipt.CommandID, len(canonical)); err != nil || got != nil {
		t.Fatalf("uncommitted receipt became visible: got %+v, err=%v", got, err)
	}
	if err := write.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	if got, err := store.ReadReceiptWithinTx(ctx, read, key, receipt.CommandID, len(receipt.Outcome)); got != nil || !errors.Is(err, ErrReceiptOutcomeTooLarge) {
		t.Fatalf("canonical outcome limit was not enforced: got %+v, err=%v", got, err)
	}
	requireReceipt(read, nullReceipt, "null")
	got := requireReceipt(read, receipt, canonical)
	got.Outcome[0] = '!'
	requireReceipt(read, receipt, canonical)

	for _, other := range []AggregateKey{
		{OrganizationID: "org_B", AggregateType: key.AggregateType, AggregateID: key.AggregateID},
		{OrganizationID: key.OrganizationID, AggregateType: "DifferentType", AggregateID: key.AggregateID},
		{OrganizationID: key.OrganizationID, AggregateType: key.AggregateType, AggregateID: "other"},
	} {
		if got, err := store.ReadReceiptWithinTx(ctx, read, other, receipt.CommandID, len(canonical)); err != nil || got != nil {
			t.Fatalf("unexpected receipt in scope %+v: got %+v, err=%v", other, got, err)
		}
	}
	if got, err := store.ReadReceiptWithinTx(ctx, read, key, "missing", len(canonical)); err != nil || got != nil {
		t.Fatalf("expected a missing command: got %+v, err=%v", got, err)
	}
	if err := read.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestReadReceiptWithinTxRejectsInvalidArguments(t *testing.T) {
	pool := poolForTest(t)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	key := fixtureKey("invalid-read-receipt")
	for _, tc := range []struct {
		name    string
		tx      pgx.Tx
		key     AggregateKey
		command string
		limit   int
	}{
		{"nil transaction", nil, key, "accept", 32},
		{"missing organization", tx, AggregateKey{AggregateType: key.AggregateType, AggregateID: key.AggregateID}, "accept", 32},
		{"missing type", tx, AggregateKey{OrganizationID: key.OrganizationID, AggregateID: key.AggregateID}, "accept", 32},
		{"missing ID", tx, AggregateKey{OrganizationID: key.OrganizationID, AggregateType: key.AggregateType}, "accept", 32},
		{"missing command", tx, key, "", 32},
		{"zero limit", tx, key, "accept", 0},
		{"negative limit", tx, key, "accept", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := (Store{}).ReadReceiptWithinTx(ctx, tc.tx, tc.key, tc.command, tc.limit); got != nil || !errors.Is(err, ErrInvalidEvent) {
				t.Fatalf("expected invalid arguments: got %+v, err=%v", got, err)
			}
		})
	}
}
