package eventsourcing

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Baseline characterization, deliberately NOT a fairness acceptance test:
// PASS reproduces the defect on the unchanged seeder. The eventual fix
// must replace the starvation assertions with bounded discovery assertions.
// Real PostgreSQL commits establish every ordering boundary; no sleeps,
// handler callbacks, claims, sequence manipulation or mocked database.
func TestESREL01_BaselineSustainedTailStarvesLateCommit(t *testing.T) {
	pool := poolForTest(t)
	c, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var version int
	if err := pool.QueryRow(c, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil || version/10000 != 16 {
		t.Fatalf("PG16 required: version=%d err=%v", version, err)
	}
	const rounds = 12
	name := "rel01-baseline"
	store := fixtureStore()
	worker := fixtureReactor(name, func(context.Context, EventEnvelope) error {
		t.Fatal("baseline must not dispatch a handler")
		return nil
	})
	appendIn := func(tx pgx.Tx, key AggregateKey, id string, events []Event) []EventEnvelope {
		t.Helper()
		batch, err := store.AppendWithinTx(c, tx, key, 0,
			EventMetadata{CommitID: id, CommandID: "cmd-" + id, ActorID: "admin_A"}, events)
		if err != nil {
			t.Fatal(err)
		}
		if err := (testStore{}).InsertReceiptWithinTx(c, tx, testReceipt{
			Key: key, CommandID: "cmd-" + id, StableActorID: "admin_A",
			CanonicalDigest: "synthetic-" + id, OriginalExpectedVersion: 0, Outcome: "ok",
		}); err != nil {
			t.Fatal(err)
		}
		return batch
	}
	committed := func(key AggregateKey, id string, events []Event) []EventEnvelope {
		t.Helper()
		tx, err := pool.Begin(c)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(c)
		batch := appendIn(tx, key, id, events)
		if err := tx.Commit(c); err != nil {
			t.Fatal(err)
		}
		return batch
	}
	seed := func(commit bool) ReactorSeedScanReport {
		t.Helper()
		tx, err := pool.Begin(c)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(c)
		report, err := seedReactorDeliveriesWithinTx(c, tx, worker)
		if err != nil {
			t.Fatal(err)
		}
		if commit {
			err = tx.Commit(c)
		} else {
			err = tx.Rollback(c)
		}
		if err != nil {
			t.Fatal(err)
		}
		return report
	}
	cursor := func() int64 {
		t.Helper()
		var id int64
		if err := pool.QueryRow(c, "SELECT after_event_id FROM es_reactor_seed_cursors WHERE org_id=$1 AND reactor=$2", worker.OrganizationID, name).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	counts := func(id int64) (source, outbox, delivery int) {
		t.Helper()
		if err := pool.QueryRow(c, "SELECT (SELECT count(*) FROM es_stored_events WHERE event_id=$1),"+
			"(SELECT count(*) FROM es_outbox WHERE event_id=$1),"+
			"(SELECT count(*) FROM es_reactor_deliveries WHERE reactor=$2 AND event_id=$1)", id, name).
			Scan(&source, &outbox, &delivery); err != nil {
			t.Fatal(err)
		}
		return
	}
	assertCounts := func(id int64, wantSource, wantOutbox, wantDelivery int) {
		t.Helper()
		s, o, d := counts(id)
		if s != wantSource || o != wantOutbox || d != wantDelivery {
			t.Fatalf("event %d source/outbox/delivery=%d/%d/%d want %d/%d/%d", id, s, o, d, wantSource, wantOutbox, wantDelivery)
		}
	}
	totalDeliveries := func(want int) {
		t.Helper()
		var total, pending int
		if err := pool.QueryRow(c, "SELECT count(*),count(*) FILTER (WHERE status='pending' AND attempts=0 AND lease_token IS NULL) "+
			"FROM es_reactor_deliveries WHERE reactor=$1", name).Scan(&total, &pending); err != nil || total != want || pending != want {
			t.Fatalf("durable seed count: total=%d unclaimed=%d want=%d err=%v", total, pending, want, err)
		}
	}
	tail := func(round int) []EventEnvelope {
		t.Helper()
		events := make([]Event, maxReactorSeedBatch)
		for i := range events {
			events[i] = invite("reader")
		}
		id := fmt.Sprintf("rel01-tail-%02d", round)
		return committed(fixtureKey(id), id, events)
	}
	assertFull := func(report ReactorSeedScanReport, round int) {
		t.Helper()
		if report.Scanned != maxReactorSeedBatch || report.Inserted != maxReactorSeedBatch ||
			report.Wrapped || report.Deferred || report.Disabled || report.Scanned > maxReactorSeedScanEvents {
			t.Fatalf("round %d expected full advancing page: %+v", round, report)
		}
	}

	// Hold the lowest ID uncommitted while a different stream commits a full
	// subscribed batch. Its lower ID is allocated but invisible to the seed.
	late, err := pool.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer late.Rollback(c)
	low := appendIn(late, fixtureKey("rel01-late"), "rel01-late", []Event{invite("reader")})[0]
	first := tail(0)
	if first[0].EventID <= low.EventID {
		t.Fatal("fixture failed to allocate strictly higher tail IDs")
	}
	assertCounts(low.EventID, 0, 0, 0)
	assertFull(seed(true), 0)
	after := cursor()
	if after != first[len(first)-1].EventID || after <= low.EventID {
		t.Fatalf("first durable cursor did not pass invisible low ID: %d", after)
	}
	totalDeliveries(maxReactorSeedBatch)
	if err := late.Commit(c); err != nil {
		t.Fatal(err)
	}
	assertCounts(low.EventID, 1, 1, 0)
	t.Logf("ES_REL_01_LATE_COMMIT low=%d cursor=%d source=1 outbox=1 delivery=0", low.EventID, after)

	for round := 1; round <= rounds; round++ {
		batch := tail(round)
		last := batch[len(batch)-1].EventID
		if batch[0].EventID <= after {
			t.Fatal("tail did not advance")
		}
		if round == 1 {
			// A losing worker sees a durable cursor lock and cannot seed
			// around it; rollback of a full page leaves both rows and cursor
			// unchanged. Neither operation is an artificial reset.
			lock, err := pool.Begin(c)
			if err != nil {
				t.Fatal(err)
			}
			defer lock.Rollback(c)
			var locked int64
			if err := lock.QueryRow(c, "SELECT after_event_id FROM es_reactor_seed_cursors WHERE org_id=$1 AND reactor=$2 FOR UPDATE",
				worker.OrganizationID, name).Scan(&locked); err != nil || locked != after {
				t.Fatalf("cursor lock: %d err=%v", locked, err)
			}
			deferred := seed(true)
			if !deferred.Deferred || deferred.Scanned != 0 || deferred.Inserted != 0 || deferred.Wrapped {
				t.Fatalf("competing seed was not deferred: %+v", deferred)
			}
			if err := lock.Rollback(c); err != nil {
				t.Fatal(err)
			}
			assertFull(seed(false), round)
			if cursor() != after {
				t.Fatal("rolled-back seed advanced cursor")
			}
			assertCounts(batch[0].EventID, 1, 1, 0)
			totalDeliveries(maxReactorSeedBatch)
			t.Log("ES_REL_01_CURSOR_LOCK_AND_ROLLBACK PASS")
		}
		// Recreate worker value, keeping the same durable tenant/name.
		// Discovery cannot depend on a process-local cursor.
		worker = fixtureReactor(name, worker.Handle)
		report := seed(true)
		assertFull(report, round)
		if got := cursor(); got != last {
			t.Fatalf("round %d durable cursor=%d want=%d", round, got, last)
		}
		after = last
		assertCounts(low.EventID, 1, 1, 0)
		assertCounts(last, 1, 1, 1)
		totalDeliveries((round + 1) * maxReactorSeedBatch)
		t.Logf("ES_REL_01_STARVED round=%d cursor=%d scanned=%d inserted=%d wrapped=%v late_delivery=0", round, after, report.Scanned, report.Inserted, report.Wrapped)
	}
	t.Logf("ES_REL_01_BASELINE_STARVATION_REPRODUCED rounds=%d late=%d cursor=%d seeded=%d", rounds, low.EventID, after, (rounds+1)*maxReactorSeedBatch)

	// Negative controls: a rolled-back source must never become eligible.
	// Foreign tenant and unsubscribed type must not create deliveries.
	aborted, err := pool.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer aborted.Rollback(c)
	ghost := appendIn(aborted, fixtureKey("rel01-aborted"), "rel01-aborted", []Event{invite("reader")})[0]
	if err := aborted.Rollback(c); err != nil {
		t.Fatal(err)
	}
	foreignKey := fixtureKey("rel01-foreign")
	foreignKey.OrganizationID = "org_B"
	foreign := committed(foreignKey, "rel01-foreign", []Event{invite("reader")})[0]
	unsubscribed := committed(fixtureKey("rel01-unsubscribed"), "rel01-unsubscribed",
		[]Event{{Type: "MembershipActivated", SchemaVersion: 1, Payload: []byte("{}")}})[0]
	// Stop replenishing subscribed events: the original algorithm can now
	// wrap. This control proves that the defect is discovery starvation, not
	// an invalid event, claim backlog or handler failure.
	wrap := seed(true)
	if !wrap.Wrapped || wrap.Inserted != 0 || cursor() != 0 {
		t.Fatalf("finite-tail control did not wrap: %+v", wrap)
	}
	recovered := seed(true)
	if recovered.Inserted != 1 || recovered.Scanned > maxReactorSeedScanEvents {
		t.Fatalf("finite-tail control failed to discover low ID: %+v", recovered)
	}
	assertCounts(low.EventID, 1, 1, 1)
	assertCounts(ghost.EventID, 0, 0, 0)
	assertCounts(foreign.EventID, 1, 1, 0)
	assertCounts(unsubscribed.EventID, 1, 1, 0)
	totalDeliveries((rounds+1)*maxReactorSeedBatch + 1)
	if again := seed(true); again.Inserted != 0 {
		t.Fatalf("duplicate seed on repeat pass: %+v", again)
	}
	assertCounts(low.EventID, 1, 1, 1)
	t.Logf("ES_REL_01_FINITE_TAIL_CONTROL PASS low=%d recovered=1 foreign=0 unsubscribed=0 rollback=0 duplicate=0", low.EventID)
}
