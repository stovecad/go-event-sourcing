package eventsourcing

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Execute the exact production transition SQL with ONLY its single clock
// sample substituted by an earlier deterministic DB timestamp. This tests
// PostgreSQL predicates, not an actual host clock jump or scheduler runtime.
// No production clock seam, duplicated transition SQL, or server clock change.
func TestPM01AControlledBackwardClockPredicates(t *testing.T) {
	p := poolForTest(t)
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	source, err := os.ReadFile("durable_timers.go")
	if err != nil {
		t.Fatal(err)
	}
	clockSQL := func(fragment string) string {
		t.Helper()
		const sample = "WITH tick AS MATERIALIZED (SELECT clock_timestamp() AS now)"
		var matched []string
		for _, literal := range strings.Split(string(source), "`") {
			if strings.HasPrefix(literal, sample) && strings.Contains(literal, fragment) {
				matched = append(matched, literal)
			}
		}
		if len(matched) != 1 {
			t.Fatalf("expected one exact transition SQL: %s", fragment)
		}
		return strings.Replace(matched[0], sample, "WITH tick AS MATERIALIZED (SELECT TIMESTAMPTZ '2000-01-02 00:00:00+00' AS now)", 1)
	}
	earlier := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	later := time.Date(2000, 1, 3, 0, 0, 0, 0, time.UTC)
	k := TimerKey{ProducerContext: "clock", OrganizationID: "org", TimerID: "one"}
	cmd := ScheduledCommand{Target: AggregateKey{OrganizationID: "org", AggregateType: "kind", AggregateID: "id"}, Type: "command", SchemaVersion: 1, Payload: json.RawMessage("{}"), DueAt: later, MaxAttempts: 2}
	tx, err := p.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(c)
	if _, err := ScheduleTimerWithinTx(c, tx, k, cmd); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(c); err != nil {
		t.Fatal(err)
	}
	tx, err = p.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(c)
	var id string
	if err := tx.QueryRow(c, "SELECT timer_id FROM es_timers WHERE timer_id='one' AND due_at<=statement_timestamp() AND next_attempt_at<=statement_timestamp() FOR UPDATE").Scan(&id); err != nil || id != "one" {
		t.Fatal("candidate before simulated regression", err)
	}
	token := strings.Repeat("a", 32)
	claimSQL := clockSQL("SET status='inflight',attempts=attempts+1")
	zero := func(q string, args ...any) {
		t.Helper()
		tag, err := tx.Exec(c, q, args...)
		if err != nil || tag.RowsAffected() != 0 {
			t.Fatalf("ineligible transition changed rows: %v %v", tag, err)
		}
	}
	one := func(q string, args ...any) {
		t.Helper()
		tag, err := tx.Exec(c, q, args...)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("eligible transition: %v %v", tag, err)
		}
	}
	zero(claimSQL, "clock", "org", id, int64(1), token, int64(1000))
	// Fixture-only relative timestamps: due past, retry availability future.
	one("UPDATE es_timers SET due_at=$1,next_attempt_at=$2 WHERE timer_id='one'", earlier, later)
	zero(claimSQL, "clock", "org", id, int64(1), token, int64(1000))
	// An expired-at-selection lease is no longer expired at the sample.
	one("UPDATE es_timers SET status='inflight',attempts=1,lease_token=$1,lease_until=$2 WHERE timer_id='one'", token, later)
	zero(claimSQL, "clock", "org", id, int64(1), strings.Repeat("b", 32), int64(1000))
	one("UPDATE es_timers SET attempts=max_attempts WHERE timer_id='one'")
	zero(clockSQL("last_error_code='lease_exhausted'"), "clock", "org", []string{id}, []int64{1})
	// Live token but clock before business due: completion must fail closed.
	one("UPDATE es_timers SET attempts=1,due_at=$1,next_attempt_at=$1 WHERE timer_id='one'", later)
	zero(clockSQL("SET status='completed'"), "clock", "org", id, int64(1), token)
	one(clockSQL("SET lease_until=GREATEST"), "clock", "org", id, int64(1), token, int64(1000))
	var until time.Time
	if err := tx.QueryRow(c, "SELECT lease_until FROM es_timers WHERE timer_id='one'").Scan(&until); err != nil || !until.Equal(later) {
		t.Fatal("renew shortened lease", err)
	}
	one(clockSQL("last_error_code='handler_failure'"), "clock", "org", id, int64(1), token, int64(1000))
	var status string
	var due, next time.Time
	var attempts int
	if err := tx.QueryRow(c, "SELECT status,due_at,next_attempt_at,attempts FROM es_timers WHERE timer_id='one'").Scan(&status, &due, &next, &attempts); err != nil || status != "pending" || !due.Equal(later) || !next.Equal(later) || attempts != 1 {
		t.Fatal("retry clamp or immutable due", err)
	}
	if err := tx.Rollback(c); err != nil {
		t.Fatal(err)
	}
	t.Log("PM01A_EXACT_SQL_CONTROLLED_BACKWARD_CLOCK_PREDICATES PASS (not a real clock jump)")
}
