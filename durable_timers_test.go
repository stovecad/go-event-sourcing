package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestTimerValidationAndIdentity(t *testing.T) {
	k := TimerKey{ProducerContext: "ctx", OrganizationID: "org", TimerID: "timer"}
	cmd := ScheduledCommand{Target: AggregateKey{OrganizationID: "org", AggregateType: "kind", AggregateID: "id"}, Type: "command", SchemaVersion: 1, Payload: json.RawMessage(" {\"x\":1} "), DueAt: time.Date(2027, 1, 1, 0, 0, 0, 1000, time.FixedZone("east", 3600))}
	normalized, err := normalizeTimerCommand(k, cmd)
	if err != nil || normalized.MaxAttempts != 5 || normalized.DueAt.Location() != time.UTC || !normalized.DueAt.Equal(cmd.DueAt) || string(normalized.Payload) != string(cmd.Payload) {
		t.Fatal("normalization", err)
	}
	ref := TimerRef{Key: k, Generation: 1}
	c := &TimerClaim{ref: ref, command: normalized, attempt: 1}
	id := c.CommandID()
	if id != "sc-es-timer-v1-abc7f141d0a820a6f5fefb6efc87dcc0ecae567782abbf26691c2f899e8bda16" {
		t.Fatal("stable command ID golden vector")
	}
	if len(id) != len("sc-es-timer-v1-")+64 || !strings.HasPrefix(id, "sc-es-timer-v1-") {
		t.Fatal("command ID")
	}
	c.attempt++
	copy := c.Command()
	copy.Payload[0] = '!'
	if c.CommandID() != id || string(c.Command().Payload) != string(cmd.Payload) || c.Attempt() != 2 || c.Ref() != ref {
		t.Fatal("stable identity or independent copy")
	}
	for _, other := range []TimerRef{
		{Key: TimerKey{ProducerContext: "other", OrganizationID: "org", TimerID: "timer"}, Generation: 1},
		{Key: TimerKey{ProducerContext: "ctx", OrganizationID: "other", TimerID: "timer"}, Generation: 1},
		{Key: k, Generation: 2},
	} {
		if timerCommandID(other) == id {
			t.Fatal("identity collision")
		}
	}
	for _, change := range []func(*ScheduledCommand){
		func(c *ScheduledCommand) { c.Target.OrganizationID = "other" },
		func(c *ScheduledCommand) { c.Type = strings.Repeat("é", 65) },
		func(c *ScheduledCommand) { c.SchemaVersion = 0 },
		func(c *ScheduledCommand) { c.Payload = json.RawMessage{'"', 0xff, '"'} },
		func(c *ScheduledCommand) { c.Payload = json.RawMessage("not json") },
		func(c *ScheduledCommand) { c.Payload = json.RawMessage(strings.Repeat(" ", 65536) + "1") },
		func(c *ScheduledCommand) { c.DueAt = time.Time{} },
		func(c *ScheduledCommand) { c.DueAt = c.DueAt.Add(time.Nanosecond) },
		func(c *ScheduledCommand) { c.MaxAttempts = 33 },
	} {
		bad := cmd
		change(&bad)
		if _, err := normalizeTimerCommand(k, bad); !errors.Is(err, ErrInvalidEvent) {
			t.Fatal("invalid command accepted")
		}
	}
	w := TimerWorker{ProducerContext: "ctx", OrganizationID: "org"}
	configured, err := w.configured()
	if err != nil || configured.LeaseDuration != 30*time.Second || configured.RetryBase != time.Second || configured.RetryMax != time.Minute {
		t.Fatal("worker defaults")
	}
	w.LeaseDuration = time.Millisecond + time.Nanosecond
	if _, err := w.configured(); !errors.Is(err, ErrInvalidEvent) {
		t.Fatal("fractional lease accepted")
	}
	var zero TimerClaim
	if err := zero.Renew(context.Background()); !errors.Is(err, ErrInvalidEvent) {
		t.Fatal("zero claim")
	}
}

// The existing root fixture is used only for the private claim-COMMIT seam.
// There is no public injected-commit API.
func TestPM01AClaimCommitAmbiguity(t *testing.T) {
	p := poolForTest(t)
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	k := TimerKey{ProducerContext: "ctx", OrganizationID: "org", TimerID: "ambiguous"}
	cmd := ScheduledCommand{Target: AggregateKey{OrganizationID: "org", AggregateType: "kind", AggregateID: "id"}, Type: "command", SchemaVersion: 1, Payload: json.RawMessage("{}"), DueAt: time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)}
	tx, err := p.Begin(c)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(c)
	if _, err := ScheduleTimerWithinTx(c, tx, k, cmd); err != nil || tx.Commit(c) != nil {
		t.Fatal("schedule", err)
	}
	w := TimerWorker{ProducerContext: "ctx", OrganizationID: "org"}
	injected := errors.New("synthetic lost claim acknowledgment")
	claim, err := w.claimDue(c, p, func(context.Context, pgx.Tx) error { return injected })
	if claim != nil || !errors.Is(err, injected) {
		t.Fatal("precommit failure exposed claim")
	}
	var status string
	var attempts int
	if err := p.QueryRow(c, "SELECT status,attempts FROM es_timers WHERE timer_id='ambiguous'").Scan(&status, &attempts); err != nil || status != "pending" || attempts != 0 {
		t.Fatal("claim rollback", err)
	}
	claim, err = w.claimDue(c, p, func(c context.Context, tx pgx.Tx) error {
		if err := tx.Commit(c); err != nil {
			return err
		}
		return injected
	})
	if claim != nil || !errors.Is(err, injected) {
		t.Fatal("ambiguous physical commit exposed claim")
	}
	var firstToken string
	if err := p.QueryRow(c, "SELECT status,attempts,lease_token FROM es_timers WHERE timer_id='ambiguous'").Scan(&status, &attempts, &firstToken); err != nil || status != "inflight" || attempts != 1 {
		t.Fatal("actual durable ambiguous claim", err)
	}
	if _, err := p.Exec(c, "UPDATE es_timers SET lease_until=clock_timestamp()-interval '1 second' WHERE timer_id='ambiguous'"); err != nil {
		t.Fatal(err)
	}
	claim, err = w.ClaimDue(c, p)
	if err != nil || claim == nil || claim.Attempt() != 2 || claim.token == firstToken {
		t.Fatal("fresh-token reclaim after ambiguity", err)
	}
	t.Log("PM01A_PHYSICAL_CLAIM_COMMIT_SYNTHETIC_LOST_ACK PASS")
}
