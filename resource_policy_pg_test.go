package eventsourcing

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestESRefactorR14_PagePolicyKeepsEarlierDeadlineAndTypeIdentity(t *testing.T) {
	var budget EventPageBudget = replayBudget(2, 1024, 4096)
	var legacy AggregateReplayBudget = budget
	if legacy != budget || MaxEventPageEvents != MaxProjectionPageEvents ||
		MaxEventPageEventBytes != MaxAggregateReplayEventBytes ||
		MaxEventPageBytes != MaxAggregateReplayPageBytes ||
		MaxEventPageTime != MaxAggregateReplayPageTime {
		t.Fatal("compatibility policy changed")
	}
	parent, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	page, cancel, count, err := startEventPage(parent, budget, 5)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	want, _ := parent.Deadline()
	got, ok := page.Deadline()
	if !ok || !got.Equal(want) || count != 2 {
		t.Fatalf("policy extended caller deadline or failed to clamp: %v %v %d", want, got, count)
	}
	for _, invalid := range []int{0, MaxEventPageEvents + 1} {
		if _, _, _, err := startEventPage(parent, budget, invalid); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("accepted invalid original count %d: %v", invalid, err)
		}
	}
	bad := budget
	bad.PageTimeout = 0
	if _, _, _, err := startEventPage(parent, bad, 1); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("accepted invalid policy: %v", err)
	}
	stop()
	if _, _, _, err := startEventPage(parent, budget, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("accepted canceled caller: %v", err)
	}
}

func TestESRefactorR14_OwnedRollbackAfterCanceledContextReleasesConnection(t *testing.T) {
	pool := poolForTest(t)
	operation, cancel := context.WithCancel(ctx)
	defer cancel()
	tx, err := pool.BeginTx(operation, pgx.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackOwnedTx(operation, tx)
	key := fixtureKey("r14-cleanup")
	if _, err := tx.Exec(operation, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) VALUES($1,$2,$3,0)",
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	cancel()
	rollbackOwnedTx(operation, tx)
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_stream_heads WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3",
		key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("rollback leaked uncommitted state: %d %v", count, err)
	}
	if err := tx.Commit(ctx); !errors.Is(err, pgx.ErrTxClosed) {
		t.Fatalf("transaction remained usable after cleanup: %v", err)
	}
	if err := appendWithDeadline(pool, key, 0, "r14-cleanup-retry", invite("reader")); err != nil {
		t.Fatalf("cleanup left a lock that blocked the writer: %v", err)
	}
}
