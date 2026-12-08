package eventsourcing

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func fixtureReactor(name string, callback ReactorHandler) Reactor {
	return Reactor{
		Name:           name,
		OrganizationID: "org_A",
		EventTypes:     []string{"MembershipInvited"},
		Store:          fixtureStore(),
		Handle:         callback,
		MaxAttempts:    3,
		LeaseDuration:  30 * time.Second,
		RetryBase:      time.Second,
		RetryMax:       10 * time.Second,
	}
}

func TestESGO01d1_DeliverCommittedOnlyAndDeduplicate(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("reactor-committed")
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	envelopes, err := fixtureStore().AppendWithinTx(ctx, tx, key, 0,
		EventMetadata{CommitID: "reactor-inflight", CommandID: "cmd-reactor", ActorID: "admin_A"},
		[]Event{invite("reader")})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	worker := fixtureReactor("invite-email", func(_ context.Context, event EventEnvelope) error {
		calls++
		if event.EventID != envelopes[0].EventID || event.Key != key ||
			event.Type != "MembershipInvited" || event.CommandID != "cmd-reactor" {
			t.Fatalf("unexpected callback envelope: %+v", event)
		}
		return nil
	})
	// A physical outbox append that has not committed cannot trigger effects.
	before, err := worker.TickOnce(ctx, pool)
	if err != nil || before.Claimed || calls != 0 {
		t.Fatalf("pre-commit event delivered: %+v err=%v", before, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := worker.TickOnce(ctx, pool)
	if err != nil || !first.Claimed || !first.Delivered || first.Attempt != 1 || calls != 1 {
		t.Fatalf("committed event was not delivered: %+v err=%v calls=%d", first, err, calls)
	}
	second, err := worker.TickOnce(ctx, pool)
	if err != nil || second.Claimed || calls != 1 {
		t.Fatalf("duplicate delivery: %+v err=%v calls=%d", second, err, calls)
	}
	var status string
	var attempts int
	if err := pool.QueryRow(ctx, "SELECT status,attempts FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2",
		worker.Name, first.EventID).Scan(&status, &attempts); err != nil {
		t.Fatal(err)
	}
	if status != "delivered" || attempts != 1 {
		t.Fatalf("incorrect persisted receipt status=%s attempts=%d", status, attempts)
	}
	// Existing foundational outbox columns are not overwritten by named
	// reactor delivery status; every subscriber has its own receipt.
	var sourceEvents, outboxEvents int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_stored_events").Scan(&sourceEvents); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_outbox").Scan(&outboxEvents); err != nil {
		t.Fatal(err)
	}
	if sourceEvents != 1 || outboxEvents != 1 {
		t.Fatalf("reactor modified event/outbox rows: %d/%d", sourceEvents, outboxEvents)
	}
}

func TestESGO01d1_RetryBackoffAndDeadLetter(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("reactor-poison")
	commitFixture(t, pool, key, 0, "reactor-poison-commit", invite("reader"))
	calls := 0
	worker := fixtureReactor("poison-handler", func(_ context.Context, _ EventEnvelope) error {
		calls++
		return errors.New("simulated secret provider failure")
	})
	worker.MaxAttempts = 2
	first, err := worker.TickOnce(ctx, pool)
	if err != nil || !first.Claimed || !first.RetryScheduled || first.DeadLettered || calls != 1 {
		t.Fatalf("first failure should schedule retry: %+v err=%v calls=%d", first, err, calls)
	}
	var state, errorCode string
	var attempts int
	var future bool
	if err := pool.QueryRow(ctx, "SELECT status,attempts,last_error_code,next_attempt_at>clock_timestamp() "+
		"FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2", worker.Name, first.EventID).
		Scan(&state, &attempts, &errorCode, &future); err != nil {
		t.Fatal(err)
	}
	if state != "pending" || attempts != 1 || !future || errorCode != "handler_failure" {
		t.Fatalf("bad retry state: %s/%d/%s/future=%v", state, attempts, errorCode, future)
	}
	idle, err := worker.TickOnce(ctx, pool)
	if err != nil || idle.Claimed || calls != 1 {
		t.Fatalf("early retry fired: %+v err=%v", idle, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE es_reactor_deliveries SET next_attempt_at=clock_timestamp()-interval '1 second' "+
		"WHERE reactor=$1 AND event_id=$2", worker.Name, first.EventID); err != nil {
		t.Fatal(err)
	}
	last, err := worker.TickOnce(ctx, pool)
	if err != nil || !last.DeadLettered || last.Attempt != 2 || !last.Claimed || calls != 2 {
		t.Fatalf("poison event should be dead: %+v err=%v calls=%d", last, err, calls)
	}
	again, err := worker.TickOnce(ctx, pool)
	if err != nil || again.Claimed || calls != 2 {
		t.Fatalf("dead letter retried unexpectedly: %+v err=%v", again, err)
	}
	if err := pool.QueryRow(ctx, "SELECT status,attempts,last_error_code FROM es_reactor_deliveries "+
		"WHERE reactor=$1 AND event_id=$2", worker.Name, first.EventID).Scan(&state, &attempts, &errorCode); err != nil {
		t.Fatal(err)
	}
	if state != "dead" || attempts != 2 || errorCode != "handler_failure" {
		t.Fatalf("unexpected DLQ state: %s/%d/%s", state, attempts, errorCode)
	}
}

func TestESGO01d1_LeaseExpiryRecoveryAndIndependentReactors(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("reactor-lease")
	commitFixture(t, pool, key, 0, "reactor-lease-commit", invite("reader"))
	var eventID int64
	if err := pool.QueryRow(ctx, "SELECT event_id FROM es_outbox").Scan(&eventID); err != nil {
		t.Fatal(err)
	}
	// Simulate worker crash after durable lease but before ACK.
	if _, err := pool.Exec(ctx, "INSERT INTO es_reactor_deliveries "+
		"(reactor,event_id,status,attempts,lease_token,lease_until) "+
		"VALUES($1,$2,'inflight',1,'orphan',clock_timestamp()-interval '1 second')",
		"reactor-A", eventID); err != nil {
		t.Fatal(err)
	}
	aCalls, bCalls := 0, 0
	a := fixtureReactor("reactor-A", func(_ context.Context, _ EventEnvelope) error { aCalls++; return nil })
	b := fixtureReactor("reactor-B", func(_ context.Context, _ EventEnvelope) error { bCalls++; return nil })
	aResult, err := a.TickOnce(ctx, pool)
	if err != nil || !aResult.Delivered || aResult.Attempt != 2 || aCalls != 1 {
		t.Fatalf("crashed lease was not recovered: %+v err=%v", aResult, err)
	}
	bResult, err := b.TickOnce(ctx, pool)
	if err != nil || !bResult.Delivered || bResult.Attempt != 1 || bCalls != 1 {
		t.Fatalf("second subscriber missed event: %+v err=%v", bResult, err)
	}
	_, err = a.TickOnce(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	_, err = b.TickOnce(ctx, pool)
	if err != nil || aCalls != 1 || bCalls != 1 {
		t.Fatalf("duplicate effects after restart: A=%d B=%d err=%v", aCalls, bCalls, err)
	}
}

func TestESGO01d1_InvertedPostgresCommitDoesNotSkipReactorDelivery(t *testing.T) {
	pool := poolForTest(t)
	keyA, keyB := fixtureKey("reactor-inverse-a"), fixtureKey("reactor-inverse-b")
	txA, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer txA.Rollback(ctx)
	envA, err := fixtureStore().AppendWithinTx(ctx, txA, keyA, 0,
		EventMetadata{CommitID: "reactor-inverse-commit-a", CommandID: "reactor-a", ActorID: "admin_A"},
		[]Event{invite("reader")})
	if err != nil {
		t.Fatal(err)
	}
	txB, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer txB.Rollback(ctx)
	envB, err := fixtureStore().AppendWithinTx(ctx, txB, keyB, 0,
		EventMetadata{CommitID: "reactor-inverse-commit-b", CommandID: "reactor-b", ActorID: "admin_A"},
		[]Event{invite("teacher")})
	if err != nil {
		t.Fatal(err)
	}
	if envA[0].EventID >= envB[0].EventID {
		t.Fatal("inverted commit fixture did not allocate lower A ID")
	}
	if err := txB.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var received []int64
	worker := fixtureReactor("inverted-commit-worker", func(_ context.Context, e EventEnvelope) error {
		received = append(received, e.EventID)
		return nil
	})
	first, err := worker.TickOnce(ctx, pool)
	if err != nil || !first.Delivered || first.EventID != envB[0].EventID {
		t.Fatalf("first committed B not delivered: %+v err=%v", first, err)
	}
	if err := txA.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	second, err := worker.TickOnce(ctx, pool)
	if err != nil || !second.Delivered || second.EventID != envA[0].EventID {
		t.Fatalf("late-committed lower ID A skipped: %+v err=%v", second, err)
	}
	if len(received) != 2 || received[0] != envB[0].EventID || received[1] != envA[0].EventID {
		t.Fatalf("inverted commit delivery order incorrect: %v", received)
	}
}

func TestESGO01d1_ConcurrentWorkerDoesNotClaimUnexpiredLease(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("reactor-concurrent")
	commitFixture(t, pool, key, 0, "reactor-concurrent-commit", invite("reader"))
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	worker := fixtureReactor("exclusive-lease", func(_ context.Context, _ EventEnvelope) error {
		once.Do(func() { close(started) })
		<-release
		return nil
	})
	results := make(chan error, 1)
	go func() {
		outcome, err := worker.TickOnce(ctx, pool)
		if err == nil && !outcome.Delivered {
			err = errors.New("first worker did not deliver")
		}
		results <- err
	}()
	<-started // handler can only start AFTER claim commit
	second, err := worker.TickOnce(ctx, pool)
	if err != nil || second.Claimed {
		t.Fatalf("second worker claimed active lease: %+v err=%v", second, err)
	}
	close(release)
	if err := <-results; err != nil {
		t.Fatal(err)
	}
}

func TestESGO01d1_RejectInvalidWorkerConfiguration(t *testing.T) {
	worker := fixtureReactor("bad", func(context.Context, EventEnvelope) error { return nil })
	worker.OrganizationID = ""
	if _, err := worker.TickOnce(ctx, nil); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("missing trusted organization accepted: %v", err)
	}
	worker.OrganizationID = "org_A"
	worker.EventTypes = nil
	if _, err := worker.TickOnce(ctx, nil); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("invalid reactor config accepted: %v", err)
	}
	worker.EventTypes = []string{"MembershipInvited"}
	worker.MaxAttempts = 99
	if _, err := worker.TickOnce(ctx, nil); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("unbounded retry count accepted: %v", err)
	}
	if _, err := (Reactor{}).TickOnce(ctx, nil); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("zero-valued reactor accepted: %v", err)
	}
}

func TestESGO01d1_OrgScopedReactorCannotConsumeForeignEvent(t *testing.T) {
	pool := poolForTest(t)
	keyA := fixtureKey("reactor-org-a")
	keyB := AggregateKey{OrganizationID: "org_B", AggregateType: keyA.AggregateType, AggregateID: "reactor-org-b"}
	commitFixture(t, pool, keyA, 0, "reactor-org-a-commit", invite("reader"))
	commitFixture(t, pool, keyB, 0, "reactor-org-b-commit", invite("teacher"))

	var aReceived, bReceived []int64
	workerA := fixtureReactor("shared-org-reactor", func(_ context.Context, event EventEnvelope) error {
		if event.Key.OrganizationID != keyA.OrganizationID {
			t.Fatalf("foreign event reached org A handler: %+v", event.Key)
		}
		aReceived = append(aReceived, event.EventID)
		return nil
	})
	workerB := fixtureReactor("shared-org-reactor", func(_ context.Context, event EventEnvelope) error {
		if event.Key.OrganizationID != keyB.OrganizationID {
			t.Fatalf("foreign event reached org B handler: %+v", event.Key)
		}
		bReceived = append(bReceived, event.EventID)
		return nil
	})
	workerB.OrganizationID = keyB.OrganizationID
	a, err := workerA.TickOnce(ctx, pool)
	if err != nil || !a.Delivered || len(aReceived) != 1 {
		t.Fatalf("org A delivery failed: %+v err=%v received=%v", a, err, aReceived)
	}
	if again, err := workerA.TickOnce(ctx, pool); err != nil || again.Claimed {
		t.Fatalf("org A worker consumed or leased foreign event: %+v err=%v", again, err)
	}
	var foreignBefore int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_reactor_deliveries d "+
		"JOIN es_stored_events e ON e.event_id=d.event_id "+
		"WHERE d.reactor=$1 AND e.org_id=$2", workerA.Name, keyB.OrganizationID).
		Scan(&foreignBefore); err != nil {
		t.Fatal(err)
	}
	if foreignBefore != 0 {
		t.Fatalf("org A worker seeded foreign delivery: %d", foreignBefore)
	}
	b, err := workerB.TickOnce(ctx, pool)
	if err != nil || !b.Delivered || len(bReceived) != 1 || b.EventID == a.EventID {
		t.Fatalf("org B delivery failed: %+v err=%v received=%v", b, err, bReceived)
	}
	if again, err := workerB.TickOnce(ctx, pool); err != nil || again.Claimed {
		t.Fatalf("org B worker consumed org A event: %+v err=%v", again, err)
	}
	if len(aReceived) != 1 || len(bReceived) != 1 {
		t.Fatalf("tenant handler overlap: A=%v B=%v", aReceived, bReceived)
	}
}

func TestESGO01d1_OrgScopedRetryDoesNotCrossTenants(t *testing.T) {
	pool := poolForTest(t)
	keyA := fixtureKey("retry-tenant-a")
	keyB := AggregateKey{OrganizationID: "org_B", AggregateType: keyA.AggregateType, AggregateID: "retry-tenant-b"}
	commitFixture(t, pool, keyA, 0, "retry-a-commit", invite("reader"))
	commitFixture(t, pool, keyB, 0, "retry-b-commit", invite("reader"))
	aCalls, bCalls := 0, 0
	a := fixtureReactor("shared-retry-reactor", func(_ context.Context, e EventEnvelope) error {
		if e.Key.OrganizationID != keyA.OrganizationID {
			t.Fatalf("foreign org A retry: %v", e.Key)
		}
		aCalls++
		return errors.New("failed domain handler")
	})
	a.MaxAttempts = 2
	b := fixtureReactor("shared-retry-reactor", func(_ context.Context, e EventEnvelope) error {
		if e.Key.OrganizationID != keyB.OrganizationID {
			t.Fatalf("foreign org B retry: %v", e.Key)
		}
		bCalls++
		return nil
	})
	b.OrganizationID = keyB.OrganizationID

	first, err := a.TickOnce(ctx, pool)
	if err != nil || !first.RetryScheduled || aCalls != 1 {
		t.Fatalf("org A retry did not persist: %+v err=%v", first, err)
	}
	deliveredB, err := b.TickOnce(ctx, pool)
	if err != nil || !deliveredB.Delivered || bCalls != 1 {
		t.Fatalf("org B failed to deliver independent event: %+v err=%v", deliveredB, err)
	}
	_, err = pool.Exec(ctx, "UPDATE es_reactor_deliveries SET next_attempt_at=clock_timestamp()-interval '1 second' "+
		"WHERE reactor=$1 AND event_id=$2", a.Name, first.EventID)
	if err != nil {
		t.Fatal(err)
	}
	if again, err := b.TickOnce(ctx, pool); err != nil || again.Claimed || bCalls != 1 {
		t.Fatalf("org B claimed org A due retry: %+v err=%v", again, err)
	}
	last, err := a.TickOnce(ctx, pool)
	if err != nil || !last.DeadLettered || aCalls != 2 {
		t.Fatalf("org A retry failed to DLQ: %+v err=%v", last, err)
	}
	if again, err := b.TickOnce(ctx, pool); err != nil || again.Claimed || bCalls != 1 {
		t.Fatalf("org B claimed org A DLQ: %+v err=%v", again, err)
	}
}

func TestESGO01d1_ThousandDeliveredAndForeignEventsDoNotLeak(t *testing.T) {
	pool := poolForTest(t)
	// Populate a realistic-sized old outbox via set-based disposable SQL.
	// The test never modifies a non-test database.
	for _, org := range []string{"org_A", "org_B"} {
		bulkID := "reactor-bulk-" + org
		if _, err := pool.Exec(ctx, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) "+
			"VALUES($1,'OrganizationMembership',$2,1024)", org, bulkID); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "INSERT INTO es_stored_events("+
			"org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,"+
			"payload,commit_id,event_ordinal,command_id,actor_id) "+
			"SELECT $1,'OrganizationMembership',$2,n,'MembershipInvited',1,"+
			"'{\"role\":\"reader\"}'::jsonb,$3,n,'bulk-import-test','admin_A' "+
			"FROM generate_series(1,1024) AS n", org, bulkID, "reactor-bulk-commit-"+org); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "INSERT INTO es_outbox(event_id) "+
			"SELECT event_id FROM es_stored_events WHERE org_id=$1 AND aggregate_id=$2",
			org, bulkID); err != nil {
			t.Fatal(err)
		}
	}
	// The tenant's old records have already been processed. Foreign records
	// are still pending, but a tenant-scoped worker must not seed or claim them.
	if _, err := pool.Exec(ctx, "INSERT INTO es_reactor_deliveries(reactor,event_id,status,attempts) "+
		"SELECT $1,e.event_id,'delivered',1 FROM es_stored_events e WHERE e.org_id='org_A' "+
		"AND e.aggregate_id='reactor-bulk-org_A'", "bulk-tenant-reactor"); err != nil {
		t.Fatal(err)
	}
	key := fixtureKey("reactor-bulk-fresh")
	commitFixture(t, pool, key, 0, "reactor-bulk-fresh-commit", invite("reader"))
	calls := 0
	worker := fixtureReactor("bulk-tenant-reactor", func(_ context.Context, e EventEnvelope) error {
		if e.Key != key {
			t.Fatalf("old delivered or foreign event reached handler: %+v", e.Key)
		}
		calls++
		return nil
	})
	result, err := worker.TickOnce(ctx, pool)
	if err != nil || !result.Delivered || calls != 1 {
		t.Fatalf("new committed local event lost among old receipts: %+v err=%v calls=%d", result, err, calls)
	}
	idle, err := worker.TickOnce(ctx, pool)
	if err != nil || idle.Claimed || calls != 1 {
		t.Fatalf("old/foreign events falsely selected: %+v err=%v", idle, err)
	}
	var foreignDeliveryCount int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM es_reactor_deliveries d "+
		"JOIN es_stored_events e ON e.event_id=d.event_id "+
		"WHERE d.reactor=$1 AND e.org_id='org_B'", worker.Name).Scan(&foreignDeliveryCount); err != nil {
		t.Fatal(err)
	}
	if foreignDeliveryCount != 0 {
		t.Fatalf("tenant worker seeded %d foreign deliveries", foreignDeliveryCount)
	}
}
