package eventsourcing

import (
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestListReactorSchemaQuarantinesWithinTx(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("quarantine-list")
	target := commitFixture(t, pool, key, 0, "quarantine-list-own", invite("reader"), invite("reader"))
	foreignKey := fixtureKey("quarantine-list-foreign-org")
	foreignKey.OrganizationID = "org_B"
	foreign := commitFixture(t, pool, foreignKey, 0, "quarantine-list-foreign-org", invite("reader"))[0]

	worker, _ := schemaQuarantineWorker(t, "quarantine-list", false)
	park := func(reactor Reactor, want EventEnvelope) {
		t.Helper()
		report, err := reactor.TickOnce(ctx, pool)
		if err != nil || !report.SchemaQuarantined || report.EventID != want.EventID ||
			report.SchemaErrorCode != ReactorSchemaCodeGap {
			t.Fatalf("park event %d: report=%+v err=%v", want.EventID, report, err)
		}
	}
	for _, event := range target {
		park(worker, event)
	}
	otherReactor := worker
	otherReactor.Name = "quarantine-list-other-reactor"
	park(otherReactor, target[0])
	otherTenant := worker
	otherTenant.OrganizationID = foreignKey.OrganizationID
	park(otherTenant, foreign)

	excluded := commitFixture(t, pool, fixtureKey("quarantine-list-excluded"), 0, "quarantine-list-excluded",
		invite("reader"), invite("reader"), invite("reader"), invite("reader"))
	if _, err := pool.Exec(ctx, `INSERT INTO es_reactor_deliveries
 (reactor,event_id,status,attempts,next_attempt_at,last_error_code)
VALUES ($1,$2,'pending',0,clock_timestamp(),''),
 ($1,$3,'dead',3,'infinity'::timestamptz,$6),
 ($1,$4,'pending',0,'infinity'::timestamptz,'not-a-schema-code'),
 ($1,$5,'pending',0,clock_timestamp(),$6)`,
		worker.Name, excluded[0].EventID, excluded[1].EventID, excluded[2].EventID, excluded[3].EventID, ReactorSchemaCodeGap); err != nil {
		t.Fatal(err)
	}

	list := func(organizationID, reactor string, afterEventID int64, limit int) []ReactorSchemaQuarantineEntry {
		t.Helper()
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		got, err := ListReactorSchemaQuarantinesWithinTx(ctx, tx, organizationID, reactor, afterEventID, limit)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		return got
	}
	assertPage := func(got []ReactorSchemaQuarantineEntry, want ...EventEnvelope) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("got %d entries, want %d: %+v", len(got), len(want), got)
		}
		for i, event := range want {
			entry := got[i]
			if entry.EventID != event.EventID || entry.Key != event.Key || entry.Type != event.Type ||
				entry.SchemaVersion != event.SchemaVersion || entry.Attempts != 0 ||
				entry.ErrorCode != ReactorSchemaCodeGap || entry.UpdatedAt.IsZero() {
				t.Fatalf("wrong entry for event %d: %+v", event.EventID, entry)
			}
		}
	}
	assertPage(list(key.OrganizationID, worker.Name, 0, 10), target...)
	first := list(key.OrganizationID, worker.Name, 0, 1)
	assertPage(first, target[0])
	second := list(key.OrganizationID, worker.Name, first[0].EventID, 1)
	assertPage(second, target[1])
	assertPage(list(key.OrganizationID, worker.Name, second[0].EventID, 1))
	assertPage(list(key.OrganizationID, otherReactor.Name, 0, 10), target[0])
	assertPage(list(foreignKey.OrganizationID, worker.Name, 0, 10), foreign)

	resume, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer resume.Rollback(ctx)
	if err := ResumeReactorSchemaQuarantineWithinTx(ctx, resume, key.OrganizationID, worker.Name, target[0].EventID); err != nil {
		t.Fatal(err)
	}
	if err := resume.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	assertPage(list(key.OrganizationID, worker.Name, 0, 10), target[1])
	assertPage(list(key.OrganizationID, otherReactor.Name, 0, 10), target[0])
}
