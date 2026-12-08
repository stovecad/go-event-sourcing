package eventsourcing

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Positive fairness regression using actual commits and durable seed rows.
// No handler, claim, sleeps, sequence manipulation or mocked database.
func TestESREL01_SustainedTailDiscoversLateCommits(t *testing.T) {
	pool := poolForTest(t)
	c, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var version int
	if err := pool.QueryRow(c, "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil || version/10000 != 16 {
		t.Fatalf("PG16 required: version=%d err=%v", version, err)
	}
	const rounds = 12
	name := "rel01-fair"
	store := fixtureStore()
	worker := fixtureReactor(name, func(context.Context, EventEnvelope) error {
		t.Fatal("fairness test must not dispatch a handler")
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
	cursor := func() (int64, int64) {
		t.Helper()
		var id, high int64
		if err := pool.QueryRow(c, "SELECT after_event_id,COALESCE(pass_ceiling,-1) FROM es_reactor_seed_cursors WHERE org_id=$1 AND reactor=$2", worker.OrganizationID, name).Scan(&id, &high); err != nil {
			t.Fatal(err)
		}
		return id, high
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
	// Three full batches make the first pass nontrivial. Two invisible
	// lower IDs commit at different points behind the advancing cursor.
	late, err := pool.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer late.Rollback(c)
	low := appendIn(late, fixtureKey("rel01-late"), "rel01-late", []Event{invite("reader")})[0]
	first := tail(0)
	secondLate, err := pool.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer secondLate.Rollback(c)
	low2 := appendIn(secondLate, fixtureKey("rel01-late2"), "rel01-late2", []Event{invite("reader")})[0]
	second, third := tail(-1), tail(-2)
	high := third[len(third)-1].EventID
	assertCounts(low.EventID, 0, 0, 0)
	assertCounts(low2.EventID, 0, 0, 0)
	check := func(report ReactorSeedScanReport, scanned, inserted int, wrapped bool) {
		t.Helper()
		if report.Scanned != scanned || report.Inserted != inserted || report.Wrapped != wrapped || report.Deferred || report.Disabled {
			t.Fatalf("unexpected seed report: %+v want %d/%d/%v", report, scanned, inserted, wrapped)
		}
	}
	check(seed(true), 64, 64, false)
	after, h := cursor()
	if after != first[len(first)-1].EventID || h != high || after <= low.EventID {
		t.Fatalf("first pass cursor/ceiling=%d/%d", after, h)
	}
	if err := late.Commit(c); err != nil {
		t.Fatal(err)
	}
	assertCounts(low.EventID, 1, 1, 0)
	above := tail(1)
	// Existing row contention, followed by rollback of actual seed work.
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
		t.Fatalf("competing seed: %+v", deferred)
	}
	if err := lock.Rollback(c); err != nil {
		t.Fatal(err)
	}
	check(seed(false), 64, 64, false)
	if a, h := cursor(); a != after || h != high {
		t.Fatalf("rollback changed durable cursor/ceiling: %d/%d", a, h)
	}
	assertCounts(second[0].EventID, 1, 1, 0)
	totalDeliveries(64)
	// Fresh worker has no process-local pass state. A successful physical
	// COMMIT whose report is discarded models the caller losing the ACK.
	worker = fixtureReactor(name, worker.Handle)
	_ = seed(true)
	if a, h := cursor(); a != second[len(second)-1].EventID || h != high {
		t.Fatalf("lost report/restart changed ceiling: %d/%d", a, h)
	}
	totalDeliveries(128)
	assertCounts(above[0].EventID, 1, 1, 0)
	if err := secondLate.Commit(c); err != nil {
		t.Fatal(err)
	}
	assertCounts(low2.EventID, 1, 1, 0)
	tail(2)
	check(seed(true), 64, 64, true)
	if a, h := cursor(); a != 0 || h != -1 {
		t.Fatalf("exact batch at H did not wrap: %d/%d", a, h)
	}
	assertCounts(above[0].EventID, 1, 1, 0)
	totalDeliveries(192)
	// Continue replenishing the tail. First subsequent pass MUST discover
	// both late IDs, before all higher missing deliveries can be seeded.
	tail(3)
	report := seed(true)
	if report.Inserted != 64 || report.Scanned > maxReactorSeedScanEvents {
		t.Fatalf("next pass resource bound: %+v", report)
	}
	assertCounts(low.EventID, 1, 1, 1)
	assertCounts(low2.EventID, 1, 1, 1)
	totalDeliveries(256)
	t.Logf("ES_REL_01_LATE_DISCOVERY_PASS low=%d second=%d old_ceiling=%d sustained_tail=true", low.EventID, low2.EventID, high)
	wraps := 1
	for round := 4; round <= rounds; round++ {
		tail(round)
		worker = fixtureReactor(name, worker.Handle)
		report := seed(true)
		if report.Scanned > maxReactorSeedScanEvents || report.Inserted > maxReactorSeedBatch || report.Deferred {
			t.Fatalf("round %d resource bound: %+v", round, report)
		}
		if report.Wrapped {
			wraps++
		}
		assertCounts(low.EventID, 1, 1, 1)
		assertCounts(low2.EventID, 1, 1, 1)
	}
	if wraps < 2 {
		t.Fatalf("sustained writer prevented repeated wraps: %d", wraps)
	}

	// Controls: aborted source, other tenant, unsubscribed type, and a
	// committed source lacking an outbox identity must not be seeded.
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
	noOutbox := committed(fixtureKey("rel01-no-outbox"), "rel01-no-outbox", []Event{invite("reader")})[0]
	if _, err := pool.Exec(c, "DELETE FROM es_outbox WHERE event_id=$1", noOutbox.EventID); err != nil {
		t.Fatal(err)
	}
	// Finite drain after sustained-write assertion, not the discovery gate.
	for i := 0; i < 32; i++ {
		report := seed(true)
		if report.Scanned > maxReactorSeedScanEvents || report.Inserted > maxReactorSeedBatch {
			t.Fatalf("drain resource bound: %+v", report)
		}
	}
	assertCounts(ghost.EventID, 0, 0, 0)
	assertCounts(foreign.EventID, 1, 1, 0)
	assertCounts(unsubscribed.EventID, 1, 1, 0)
	assertCounts(noOutbox.EventID, 1, 0, 0)
	assertCounts(low.EventID, 1, 1, 1)
	assertCounts(low2.EventID, 1, 1, 1)
	totalDeliveries((rounds+3)*maxReactorSeedBatch + 2)
	t.Logf("ES_REL_01_FAIRNESS_PASS wraps=%d, late=2, rollback/defer/lost-report/tenant/type/outbox/dedup PASS", wraps)
}
