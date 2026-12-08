package eventsourcing

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestESGO01x_ActualCanonicalSQLSuppressesCumulativePayloadTransfer(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("page-sql-transfer-budget")
	payload, err := json.Marshal(map[string]string{"role": "reader", "padding": strings.Repeat("x", 2048)})
	if err != nil {
		t.Fatal(err)
	}
	event := Event{Type: "MembershipInvited", SchemaVersion: 1, Payload: payload}
	commitFixture(t, pool, key, 0, "page-sql-transfer-commit", event, event, event, invite("tail"))
	foreign := key
	foreign.OrganizationID = "org_B"
	commitFixture(t, pool, foreign, 0, "page-sql-transfer-foreign", event)
	store := fixtureStore()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)

	var rowBytes int64
	if err := tx.QueryRow(ctx, "SELECT octet_length(payload::text)::bigint FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=1", key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&rowBytes); err != nil {
		t.Fatal(err)
	}
	// Directly consume EVERY row from the actual production SQL, including
	// those pgx would drain after the public API rejects the second event.
	// Each large event fits individually; only the first fits in total.
	rows, err := tx.Query(ctx, streamPageBudgetedQuery, key.OrganizationID, key.AggregateType, key.AggregateID, int64(0), 4, rowBytes, rowBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	count := 0
	var transferred int64
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			t.Fatal(err)
		}
		count++
		if values[0] != int64(4) || values[2] != int64(count) {
			t.Fatalf("changed observed head or stream continuity at row %d", count)
		}
		if count == 1 {
			if values[5] == nil || values[6] != rowBytes {
				t.Fatal("exact boundary payload was suppressed")
			}
			transferred += values[6].(int64)
		} else if values[5] != nil {
			t.Fatalf("row %d transferred JSON beyond cumulative ceiling", count)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil || count != 4 || transferred != rowBytes {
		t.Fatalf("incorrect SQL transfer: count=%d bytes=%d err=%v", count, transferred, err)
	}
	t.Logf("canonical SQL: %d rows, JSON transfer %d bytes at exact page ceiling %d; remaining payloads SQL NULL", count, transferred, rowBytes)

	// The public canonical path must fail as one page rather than applying
	// the valid prefix. A smaller page resumes without losing any event.
	root := newReplayMemberRoot(t, key, store.Registry)
	p, err := ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root, replayBudget(4, rowBytes, rowBytes), nil)
	if !errors.Is(err, ErrReplayBudgetExceeded) || p.Applied != 0 || root.Version() != 0 {
		t.Fatalf("rejected page published progress: %+v err=%v", p, err)
	}
	for version := int64(1); version <= 4; version++ {
		p, err = ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root, replayBudget(1, rowBytes, rowBytes), nil)
		if err != nil || p.Applied != 1 || root.Version() != version || p.Complete != (version == 4) {
			t.Fatalf("resume changed history at %d: %+v err=%v", version, p, err)
		}
	}
	state, err := root.State()
	if err != nil || state.Seen != 4 || state.Role != "tail" {
		t.Fatalf("incorrect replay after budget retry: %+v err=%v", state, err)
	}
	legacy, err := store.LoadStreamPageWithinTx(ctx, tx, key, 0, 4)
	if err != nil || len(legacy) != 4 || len(legacy[1].Payload) == 0 {
		t.Fatalf("legacy count-only query changed: count=%d err=%v", len(legacy), err)
	}
}
