package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestESGO01w_BudgetedQueryLookaheadBytesAndRetry(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("history-budget")
	large, err := json.Marshal(map[string]string{"role": "large", "padding": strings.Repeat("x", 4096)})
	if err != nil {
		t.Fatal(err)
	}
	source := commitFixture(t, pool, key, 0, "history-budget-commit", invite("first"),
		Event{Type: "MembershipInvited", SchemaVersion: 1, Payload: large}, invite("third"))
	foreign := key
	foreign.OrganizationID = "org_B"
	commitFixture(t, pool, foreign, 0, "history-budget-foreign", invite("foreign"))
	store := fixtureStore()
	tx := eventQueryReadTx(t, pool)
	q := EventQueryFilter{OrganizationID: key.OrganizationID, AggregateType: key.AggregateType, AggregateID: key.AggregateID, Limit: 3}
	budget := replayBudget(1, 1024, 1024)
	first, err := store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if err != nil || len(first.Events) != 1 || first.Events[0].EventID != source[0].EventID || !first.HasMore || first.Next == nil {
		t.Fatalf("oversized lookahead incorrectly consumed budget: count=%d more=%v err=%v", len(first.Events), first.HasMore, err)
	}
	q.After = first.Next
	result, err := store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if !errors.Is(err, ErrReplayBudgetExceeded) || len(result.Events) != 0 || result.Next != nil || result.HasMore {
		t.Fatalf("oversize event escaped or advanced cursor: count=%d err=%v", len(result.Events), err)
	}
	budget = replayBudget(1, 8192, 8192)
	second, err := store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if err != nil || len(second.Events) != 1 || second.Events[0].EventID != source[1].EventID || !second.HasMore || second.Next == nil {
		t.Fatalf("retry skipped rejected event: count=%d err=%v", len(second.Events), err)
	}
	q.After = second.Next
	third, err := store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if err != nil || len(third.Events) != 1 || third.Events[0].EventID != source[2].EventID || third.HasMore {
		t.Fatalf("final page mismatch: count=%d err=%v", len(third.Events), err)
	}

	// All rows individually fit, but the requested page does not. Do not
	// publish the valid prefix or fabricate a cursor past the offending row.
	q.After = nil
	budget = replayBudget(3, 8192, 4096)
	result, err = store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if !errors.Is(err, ErrReplayBudgetExceeded) || len(result.Events) != 0 || result.Next != nil || result.HasMore {
		t.Fatalf("cumulative budget failure published partial page: count=%d err=%v", len(result.Events), err)
	}
	budget = replayBudget(3, 8192, 16384)
	all, err := store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if err != nil || len(all.Events) != len(source) || all.HasMore {
		t.Fatalf("larger budget did not recover full page: count=%d err=%v", len(all.Events), err)
	}
	for i, ev := range all.Events {
		if ev.EventID != source[i].EventID || ev.Key != key || ev.CommandID != source[i].CommandID {
			t.Fatal("budgeted query changed event identity/order")
		}
	}
	// Test the actual SQL suppression, not just the Go error: lookahead
	// metadata remains observable but its oversized JSON is SQL NULL.
	var suppressed bool
	rows, err := tx.Query(ctx, eventQueryBudgetedSelection, key.OrganizationID, key.AggregateType, key.AggregateID,
		true, []string(nil), 0, 0, int64(0), int64(0), false, "", "", int64(0), 2, int64(1024), int64(1024))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			t.Fatal(err)
		}
		count++
		if count == 2 {
			suppressed = values[7] == nil
		}
	}
	if err := rows.Err(); err != nil || count != 2 || !suppressed {
		t.Fatalf("lookahead payload transferred: rows=%d suppressed=%v err=%v", count, suppressed, err)
	}
}

func TestESGO01w_BudgetedQueryCancellationAndStableRead(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("history-budget-stable")
	commitFixture(t, pool, key, 0, "history-budget-stable-first", invite("first"), invite("second"))
	store := fixtureStore()
	tx := eventQueryReadTx(t, pool)
	q := EventQueryFilter{OrganizationID: key.OrganizationID, AggregateType: key.AggregateType, AggregateID: key.AggregateID, Limit: 1}
	budget := replayBudget(1, 1024, 1024)
	first, err := store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if err != nil || first.Next == nil || !first.HasMore {
		t.Fatalf("initial page failed: %v", err)
	}
	commitFixture(t, pool, key, 2, "history-budget-stable-later", invite("later"))
	q.After = first.Next
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	page, err := store.QueryEventsPageBudgetedWithinTx(canceled, tx, q, budget)
	if !errors.Is(err, context.Canceled) || len(page.Events) != 0 || page.Next != nil || page.HasMore {
		t.Fatalf("canceled query returned progress: %v", err)
	}
	page, err = store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, budget)
	if err != nil || len(page.Events) != 1 || page.Events[0].StreamVersion != 2 || page.HasMore {
		t.Fatalf("stable snapshot changed after later commit: count=%d err=%v", len(page.Events), err)
	}
	// Fresh transaction sees the later event; historical cursor remains a
	// browsing cursor, not a promise to discover all late cross-stream writes.
	fresh := eventQueryReadTx(t, pool)
	q.After = page.Next
	page, err = store.QueryEventsPageBudgetedWithinTx(ctx, fresh, q, budget)
	if err != nil || len(page.Events) != 1 || page.Events[0].StreamVersion != 3 || page.HasMore {
		t.Fatalf("fresh read failed: count=%d err=%v", len(page.Events), err)
	}

	// Cancel from the actual registry validator after loading the first row.
	// No successful prefix may escape when the page is canceled mid-flight.
	midCtx, stop := context.WithCancel(ctx)
	defer stop()
	registry := NewRegistry()
	if err := registry.Register("MembershipInvited", 1, func(json.RawMessage) error {
		stop()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	mid, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer mid.Rollback(ctx)
	q.After = nil
	page, err = (Store{Registry: registry}).QueryEventsPageBudgetedWithinTx(midCtx, mid, q, budget)
	if !errors.Is(err, context.Canceled) || len(page.Events) != 0 || page.Next != nil || page.HasMore {
		t.Fatalf("mid-validation cancellation published page: %v", err)
	}
}

// Wrap real PG rows to inject a deterministic error reported only by Close.
// This reproduces the pgx drain-error contract without disrupting a runner's
// database connection or adding a production interface solely for testing.
type queryCloseErrorTx struct {
	pgx.Tx
	failure error
}

func (tx queryCloseErrorTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	rows, err := tx.Tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return &queryCloseErrorRows{Rows: rows, failure: tx.failure}, nil
}

type queryCloseErrorRows struct {
	pgx.Rows
	failure error
	closed  bool
}

func (rows *queryCloseErrorRows) Close() {
	rows.Rows.Close()
	rows.closed = true
}

func (rows *queryCloseErrorRows) Err() error {
	if err := rows.Rows.Err(); err != nil {
		return err
	}
	if rows.closed {
		return rows.failure
	}
	return nil
}

func TestESGO01w_QueryDrainErrorDiscardsLookaheadCursor(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("history-query-drain")
	commitFixture(t, pool, key, 0, "history-query-drain-commit", invite("first"), invite("second"))
	store := fixtureStore()
	q := EventQueryFilter{OrganizationID: key.OrganizationID, AggregateType: key.AggregateType, AggregateID: key.AggregateID, Limit: 1}
	tx := eventQueryReadTx(t, pool)
	failure := errors.New("injected row drain failure")
	wrapped := queryCloseErrorTx{Tx: tx, failure: failure}
	for _, budgeted := range []bool{false, true} {
		var page EventQueryPage
		var err error
		if budgeted {
			page, err = store.QueryEventsPageBudgetedWithinTx(ctx, wrapped, q, replayBudget(1, 1024, 1024))
		} else {
			page, err = store.QueryEventsPageWithinTx(ctx, wrapped, q)
		}
		if !errors.Is(err, failure) || len(page.Events) != 0 || page.Next != nil || page.HasMore {
			t.Fatalf("drain error published page: budgeted=%v count=%d err=%v", budgeted, len(page.Events), err)
		}
	}
	page, err := store.QueryEventsPageBudgetedWithinTx(ctx, tx, q, replayBudget(1, 1024, 1024))
	if err != nil || len(page.Events) != 1 || page.Events[0].StreamVersion != 1 || !page.HasMore || page.Next == nil {
		t.Fatalf("clean query did not resume from original cursor: count=%d err=%v", len(page.Events), err)
	}
}
