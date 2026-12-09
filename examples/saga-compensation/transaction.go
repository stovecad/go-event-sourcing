package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
)

// The application owns canonical scope/schema binding and verifies provider
// evidence outside the transaction. This hook reauthorizes the exact input
// and holds any required authority locks FIRST, including on receipt recovery.
// It must not perform external I/O or trust delivery headers as grants.
type authorize func(context.Context, pgx.Tx, scope, command) error
type command struct {
	ID, Actor string
	Expected  int64
	Input     input
}
type outcome struct {
	Schema                     int
	State                      state
	Version, Expected, EventID int64
	Commit, CommandID, Phase   string
	Input                      input
	Changed                    bool
	Intent                     intent
	Now                        string
}

// Raw is the exact committed Inbox outcome for a delivered provider result.
// Local command receipts are JSONB; their comparison is semantic.
type delivery struct {
	outcome
	Raw []byte
}

type staged struct {
	result outcome
	raw    []byte
	root   *es.AggregateRoot[state]
	events []es.EventEnvelope
	claim  *es.TimerClaim
}

func (c command) incoming() bool { return c.Input.Kind == forward || c.Input.Kind == release }
func (c command) firing() bool   { return c.Input.Kind == deadline || c.Input.Kind == watchdog }
func (c command) valid(s scope) bool {
	if !s.valid() || !name(c.ID) || !name(c.Actor) {
		return false
	}
	if c.incoming() {
		return c.Expected == -1 && ((c.Input.Step == 0 && c.Actor == "stock") || (c.Input.Step == 1 && c.Actor == "carrier"))
	}
	if c.firing() {
		return c.Actor == "timer" && c.Expected >= -1 && c.ID == firingID(c.Input.Ref)
	}
	return c.Expected >= 0 && !strings.HasPrefix(c.ID, "sc-es-timer-v1-")
}
func (c command) key(s scope) es.InboxKey {
	return es.InboxKey{OrganizationID: s.Key.OrganizationID, Consumer: "fulfillment-saga-results-v1", Source: c.Actor, MessageID: c.ID}
}
func (c command) fingerprint(s scope) es.InboxFingerprint {
	raw, _ := json.Marshal(c.Input)
	return es.InboxFingerprint{Version: 1, Digest: s.digest("fulfillment-saga/inbox/v1", c.Actor, c.ID, string(raw))}
}
func (c command) digest(s scope) string {
	raw, _ := json.Marshal(c.Input)
	h := s.digest("fulfillment-saga/command/v1", c.ID, c.Actor, strconv.FormatInt(c.Expected, 10), string(raw))
	return hex.EncodeToString(h[:])
}
func (c command) eventID(s scope) string {
	h := s.digest("fulfillment-saga/event-command/v1", "command", c.ID)
	if c.incoming() {
		h = s.digest("fulfillment-saga/event-command/v1", "inbox", c.Actor, c.ID)
	}
	return "sg-v1-" + hex.EncodeToString(h[:])
}
func (c command) commitID(s scope) string {
	h := s.digest("fulfillment-saga/commit/v1", c.eventID(s))
	return "sg-v1-" + hex.EncodeToString(h[:])
}
func lockHead(ctx context.Context, tx pgx.Tx, s scope) (int64, error) {
	var version int64
	err := tx.QueryRow(ctx, `SELECT head_version FROM es_stream_heads WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 FOR UPDATE`, s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err == nil && version == 0 {
		return 0, inconsistent
	}
	return version, err
}

// A total budget across all pages. Nothing is published before complete replay.
func restore(ctx context.Context, tx pgx.Tx, s scope, store es.Store) (*es.AggregateRoot[state], error) {
	ctx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	root, err := newRoot(s, store)
	if err != nil {
		return nil, err
	}
	remainingEvents, remainingBytes := 256, int64(2<<20)
	for remainingEvents > 0 && remainingBytes > 0 {
		budget := es.AggregateReplayBudget{MaxEvents: min(32, remainingEvents), MaxEventBytes: min(64<<10, remainingBytes), MaxPageBytes: min(256<<10, remainingBytes), PageTimeout: time.Second}
		page, err := es.ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root, budget, nil)
		if err != nil {
			return nil, err
		}
		remainingEvents -= page.Applied
		remainingBytes -= page.PayloadBytes
		if page.Complete {
			if root.Version() == 0 {
				var exists bool
				err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM es_stream_heads WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3) OR EXISTS(SELECT 1 FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3)`, s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID).Scan(&exists)
				if err != nil {
					return nil, err
				}
				if exists {
					return nil, inconsistent
				}
			}
			v, err := root.State()
			if err != nil || v.Scope != s {
				return nil, inconsistent
			}
			return root, nil
		}
	}
	return nil, es.ErrReplayBudgetExceeded
}
func historical(ctx context.Context, tx pgx.Tx, s scope, version int64) (change, es.EventEnvelope, error) {
	var e es.EventEnvelope
	e.Key, e.StreamVersion = s.Key, version
	err := tx.QueryRow(ctx, `SELECT event_id,event_type,event_schema_version,CASE WHEN octet_length(payload::text)<=65536 THEN payload END,commit_id,command_id,actor_id FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=$4`, s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID, version).Scan(&e.EventID, &e.Type, &e.SchemaVersion, &e.Payload, &e.CommitID, &e.CommandID, &e.ActorID)
	if err != nil {
		return change{}, e, err
	}
	ch, err := codec.DecodeEnvelope(e)
	if err != nil || ch.After.Scope != s {
		return change{}, e, inconsistent
	}
	return ch, e, nil
}
func sameCommand(a, b es.ScheduledCommand) bool {
	return a.Target == b.Target && a.Type == b.Type && a.SchemaVersion == b.SchemaVersion && bytes.Equal(a.Payload, b.Payload) && a.DueAt.Equal(b.DueAt) && a.MaxAttempts == b.MaxAttempts
}
func timerEvidence(ctx context.Context, tx pgx.Tx, s scope, t timer) (string, error) {
	want, err := scheduled(s, t)
	if err != nil {
		return "", err
	}
	var got es.ScheduledCommand
	got.Target.OrganizationID = s.Key.OrganizationID
	var status string
	err = tx.QueryRow(ctx, `SELECT aggregate_type,aggregate_id,command_type,command_schema_version,payload,due_at,max_attempts,status FROM es_timers WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4 FOR UPDATE`, t.Ref.Key.ProducerContext, t.Ref.Key.OrganizationID, t.Ref.Key.TimerID, t.Ref.Generation).Scan(&got.Target.AggregateType, &got.Target.AggregateID, &got.Type, &got.SchemaVersion, &got.Payload, &got.DueAt, &got.MaxAttempts, &status)
	if err != nil {
		return "", err
	}
	if !sameCommand(got, want) {
		return "", inconsistent
	}
	return status, nil
}
func eventExists(ctx context.Context, tx pgx.Tx, s scope, c command) (bool, error) {
	var found bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND command_id=$4)`, s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID, c.eventID(s)).Scan(&found)
	return found, err
}
func readReceipt(ctx context.Context, tx pgx.Tx, s scope, c *command) ([]byte, error) {
	var actor, digest string
	var expected int64
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT actor_id,digest,original_expected_version,CASE WHEN octet_length(outcome::text)<=65536 THEN outcome END FROM es_receipts WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND command_id=$4`, s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID, c.ID).Scan(&actor, &digest, &expected, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	// A new timer invocation has no scheduled expected version. For recovery,
	// use the original receipt's observed version, never the current head.
	if c.firing() && c.Expected == -1 {
		c.Expected = expected
	}
	if actor != c.Actor || expected != c.Expected || digest != c.digest(s) || len(raw) == 0 {
		return nil, inconsistent
	}
	return raw, nil
}
func decodeOutcome(raw []byte) (outcome, error) {
	var o outcome
	if len(raw) == 0 || len(raw) > 64<<10 {
		return o, inconsistent
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&o) != nil || d.Decode(new(any)) != io.EOF || o.Schema != 1 {
		return outcome{}, inconsistent
	}
	canonical, err := json.Marshal(o)
	if err != nil || len(canonical) > 16<<10 {
		return outcome{}, inconsistent
	}
	return o, nil
}
func corroborateIntent(ctx context.Context, tx pgx.Tx, s scope, e es.EventEnvelope, want intent) error {
	rows, err := tx.Query(ctx, `SELECT integration_ordinal,producer_context,event_type,event_schema_version,payload FROM es_integration_events WHERE source_event_id=$1 ORDER BY integration_ordinal`, e.EventID)
	if err != nil {
		return err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var ordinal, version int
		var producer, typ string
		var raw []byte
		if err := rows.Scan(&ordinal, &producer, &typ, &version, &raw); err != nil {
			return err
		}
		payload, _ := json.Marshal(want)
		if count != 0 || want == (intent{}) || ordinal != 0 || producer != s.Context || typ != "FulfillmentSagaAction" || version != 1 || !bytes.Equal(raw, payload) {
			return inconsistent
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if (want == (intent{}) && count != 0) || (want != (intent{}) && count != 1) {
		return inconsistent
	}
	return nil
}

// Every timer read/write is ordered by immutable key after the stream head.
func sortedTimers(a, b state) []timer {
	m := map[es.TimerRef]timer{}
	for _, t := range append(a.timers(), b.timers()...) {
		m[t.Ref] = t
	}
	out := make([]timer, 0, len(m))
	for _, t := range m {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Ref.Key.TimerID < out[j].Ref.Key.TimerID })
	return out
}
func lookupTimer(s state, ref es.TimerRef) (timer, bool) {
	for _, t := range s.timers() {
		if t.Ref == ref {
			return t, true
		}
	}
	return timer{}, false
}
func activeStatus(status string) bool {
	return status == "pending" || status == "inflight" || status == "dead"
}
func expectedDisposition(ch change, t timer) string {
	if next, ok := lookupTimer(ch.After, t.Ref); ok {
		return next.Disposition
	}
	// Only a fired watchdog can be replaced by another generation/slot.
	if ch.Input.Kind == watchdog && ch.Input.Ref == t.Ref {
		return completed
	}
	return ""
}

// Corroborate original and current timer evidence in one canonical lock order.
// A historical active watchdog not present in the current state was replaced
// only by a successfully completed firing; its retained row must say so.
func corroborateTimers(ctx context.Context, tx pgx.Tx, s scope, ch change, current state) error {
	m := map[es.TimerRef]timer{}
	for _, t := range sortedTimers(ch.Before, ch.After) {
		m[t.Ref] = t
	}
	for _, t := range current.timers() {
		m[t.Ref] = t
	}
	all := make([]timer, 0, len(m))
	for _, t := range m {
		all = append(all, t)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].Ref.Key.TimerID < all[j].Ref.Key.TimerID })
	for _, t := range all {
		status, err := timerEvidence(ctx, tx, s, t)
		if err != nil {
			return err
		}
		want := expectedDisposition(ch, t)
		if ct, ok := lookupTimer(current, t.Ref); ok {
			want = ct.Disposition
		} else if want == active && t.Kind == watchdog {
			want = completed
		}
		if want == active {
			if !activeStatus(status) {
				return inconsistent
			}
		} else if want == "" || status != want {
			return inconsistent
		}
	}
	return nil
}
func validateOutcome(ctx context.Context, tx pgx.Tx, s scope, c command, o outcome, head int64, current state) error {
	if o.State.Scope != s || o.Phase != o.State.phase() || o.Input != c.Input || o.CommandID != c.eventID(s) || o.Version < 1 || o.Version > head || o.EventID < 1 || (!c.incoming() && o.Expected != c.Expected) {
		return inconsistent
	}
	ch, e, err := historical(ctx, tx, s, o.Version)
	if err != nil {
		return err
	}
	if e.EventID != o.EventID || ch.After != o.State {
		return inconsistent
	}
	if o.Changed {
		if o.Expected != o.Version-1 || o.Commit != c.commitID(s) || e.CommitID != o.Commit || e.CommandID != o.CommandID || e.ActorID != c.Actor || ch.Input != c.Input || ch.Intent != o.Intent || ch.Now != o.Now {
			return inconsistent
		}
	} else {
		exists, err := eventExists(ctx, tx, s, c)
		if err != nil {
			return err
		}
		want, err := transition(ch.After, c.Input, o.Now)
		if err != nil || exists || want.Before != want.After || want.Intent != (intent{}) || o.Commit != "" || o.Intent != (intent{}) || o.Expected != o.Version || c.firing() {
			return inconsistent
		}
	}
	if err := corroborateIntent(ctx, tx, s, e, ch.Intent); err != nil {
		return err
	}
	return corroborateTimers(ctx, tx, s, ch, current)
}
func applyTimers(ctx context.Context, tx pgx.Tx, s scope, ch change, c command, claim *es.TimerClaim) error {
	for _, t := range sortedTimers(ch.Before, ch.After) {
		old, exists := lookupTimer(ch.Before, t.Ref)
		if !exists {
			if t.Disposition != active {
				return inconsistent
			}
			want, err := scheduled(s, t)
			if err != nil {
				return err
			}
			ref, err := es.ScheduleTimerWithinTx(ctx, tx, t.Ref.Key, want)
			if err != nil {
				return err
			}
			if ref != t.Ref {
				return inconsistent
			}
			continue
		}
		status, err := timerEvidence(ctx, tx, s, old)
		if err != nil {
			return err
		}
		next := expectedDisposition(ch, t)
		if old.Disposition != active {
			if status != old.Disposition || next != old.Disposition {
				return inconsistent
			}
			continue
		}
		if !activeStatus(status) {
			return inconsistent
		}
		if c.Input.Kind == dead && t.Ref == c.Input.Ref && status != "dead" {
			return inconsistent
		}
		if c.firing() && t.Ref == c.Input.Ref {
			want, err := scheduled(s, old)
			if err != nil || claim == nil || claim.Ref() != t.Ref || claim.CommandID() != c.ID || !sameCommand(claim.Command(), want) || status != "inflight" || next != completed {
				return inconsistent
			}
			continue
		}
		if next == cancelled {
			if err := es.CancelTimerWithinTx(ctx, tx, t.Ref); err != nil {
				return err
			}
		} else if next != active {
			return inconsistent
		}
		// Retryable failure cannot revive a dead watchdog. Inspect it explicitly.
		if status == "dead" && t.Kind == watchdog && ch.Before.Steps[t.Step].Compensation == awaiting && ch.After.Steps[t.Step].Compensation == retryWait {
			return inconsistent
		}
	}
	return nil
}

// stage only writes within the caller transaction. EVERY error, including a
// Go-only validation error after SQL writes, requires full rollback.
func stage(ctx context.Context, tx pgx.Tx, store es.Store, s scope, c command, auth authorize, claim *es.TimerClaim, recovering bool) (staged, error) {
	return stageWithFault(ctx, tx, store, s, c, auth, claim, recovering, nil)
}

// Optional fault is an example test seam; no external calls or extra subsystem.
func stageWithFault(ctx context.Context, tx pgx.Tx, store es.Store, s scope, c command, auth authorize, claim *es.TimerClaim, recovering bool, fault func(string) error) (staged, error) {
	checkpoint := func(point string) error {
		if fault != nil {
			return fault(point)
		}
		return nil
	}
	if ctx == nil || tx == nil || auth == nil || !c.valid(s) || (!c.firing() && claim != nil) {
		return staged{}, es.ErrInvalidEvent
	}
	if _, ok := ctx.Deadline(); !ok {
		return staged{}, es.ErrInvalidEvent
	}
	var isolation string
	if err := tx.QueryRow(ctx, "SHOW transaction_isolation").Scan(&isolation); err != nil {
		return staged{}, err
	}
	if isolation != "read committed" {
		return staged{}, es.ErrInvalidEvent
	}
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='8s'; SET LOCAL idle_in_transaction_session_timeout='12s'"); err != nil {
		return staged{}, err
	}
	if err := auth(ctx, tx, s, c); err != nil {
		return staged{}, err
	}
	var inbox *es.InboxClaim
	var raw []byte
	if c.incoming() {
		// Observe first only for recovery. Absence is NOT proof of rollback;
		// the exact Claim below arbitrates any still-in-flight insertion.
		if recovering {
			rec, err := store.ReadInboxWithinTx(ctx, tx, c.key(s), c.fingerprint(s))
			if err != nil {
				return staged{}, err
			}
			if rec != nil {
				raw = rec.Outcome
			}
		}
		if raw == nil {
			cl, rec, err := store.ClaimInboxWithinTx(ctx, tx, c.key(s), c.fingerprint(s))
			if err != nil {
				return staged{}, err
			}
			inbox = cl
			if rec != nil {
				raw = rec.Outcome
			}
		}
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", s.fence()); err != nil {
		return staged{}, err
	}
	if !c.incoming() {
		var err error
		raw, err = readReceipt(ctx, tx, s, &c)
		if err != nil {
			return staged{}, err
		}
	}
	head, err := lockHead(ctx, tx, s)
	if err != nil {
		return staged{}, err
	}
	root, err := restore(ctx, tx, s, store)
	if err != nil {
		return staged{}, err
	}
	if root.Version() != head {
		return staged{}, inconsistent
	}
	if raw != nil {
		o, err := decodeOutcome(raw)
		if err != nil {
			return staged{}, err
		}
		current, err := root.State()
		if err != nil {
			return staged{}, err
		}
		if err := validateOutcome(ctx, tx, s, c, o, head, current); err != nil {
			return staged{}, err
		}
		return staged{result: o, raw: raw}, nil
	}
	exists, err := eventExists(ctx, tx, s, c)
	if err != nil {
		return staged{}, err
	}
	if exists {
		return staged{}, inconsistent
	}
	// A receipt-absent recovery must carry the original under-fence version.
	// Without that binding, fail closed rather than treating recovery as new work.
	if recovering && c.firing() && c.Expected == -1 {
		return staged{}, es.ErrInvalidEvent
	}
	if c.incoming() || (c.firing() && c.Expected == -1) {
		c.Expected = head
	}
	if c.Expected != head {
		return staged{}, es.ErrVersionConflict
	}
	if c.firing() && claim == nil {
		return staged{}, es.ErrInvalidEvent
	}
	before, err := root.State()
	if err != nil {
		return staged{}, err
	}
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return staged{}, err
	}
	ch, err := transition(before, c.Input, now.UTC().Truncate(time.Microsecond).Format(time.RFC3339Nano))
	if err != nil {
		return staged{}, err
	}
	p := staged{root: root, claim: claim, result: outcome{Schema: 1, State: ch.After, Phase: ch.After.phase(), Version: head, Expected: head, CommandID: c.eventID(s), Input: c.Input, Changed: ch.Before != ch.After, Intent: ch.Intent, Now: ch.Now}}
	if p.result.Changed {
		event, err := codec.Encode(ch)
		if err != nil {
			return staged{}, err
		}
		if err := root.Record(event); err != nil {
			return staged{}, err
		}
		meta := es.EventMetadata{CommitID: c.commitID(s), CommandID: c.eventID(s), ActorID: c.Actor}
		events, _, err := es.AppendAggregatePendingWithIntegrationWithinTx(ctx, tx, store, root, meta, mapping(s))
		if err != nil {
			return staged{}, err
		}
		if len(events) != 1 {
			return staged{}, inconsistent
		}
		p.events = events
		p.result.Version = events[0].StreamVersion
		p.result.EventID = events[0].EventID
		p.result.Commit = meta.CommitID
		if err := checkpoint("append"); err != nil {
			return staged{}, err
		}
		if err := applyTimers(ctx, tx, s, ch, c, claim); err != nil {
			return staged{}, err
		}
		if err := checkpoint("timers"); err != nil {
			return staged{}, err
		}
	} else {
		if claim != nil || head == 0 || ch.Intent != (intent{}) {
			return staged{}, inconsistent
		}
		old, e, err := historical(ctx, tx, s, head)
		if err != nil {
			return staged{}, err
		}
		if old.After != before {
			return staged{}, inconsistent
		}
		p.result.EventID = e.EventID
		if err := corroborateIntent(ctx, tx, s, e, old.Intent); err != nil {
			return staged{}, err
		}
		if err := corroborateTimers(ctx, tx, s, old, before); err != nil {
			return staged{}, err
		}
	}
	p.raw, err = json.Marshal(p.result)
	if err != nil || len(p.raw) > 16<<10 {
		return staged{}, inconsistent
	}
	if inbox != nil {
		err = inbox.CompleteWithinTx(ctx, p.raw)
	} else {
		err = store.InsertReceiptWithinTx(ctx, tx, es.Receipt{Key: s.Key, CommandID: c.ID, ActorID: c.Actor, CanonicalDigest: c.digest(s), OriginalExpectedVersion: es.ExpectedVersion(c.Expected), Outcome: p.raw})
	}
	if err != nil {
		return staged{}, err
	}
	if err := checkpoint("receipt"); err != nil {
		return staged{}, err
	}
	return p, nil
}

// The existing final timer lease fence is the last write before COMMIT.
// No private root/result/ACK survives an uncertain COMMIT.
func finish(ctx context.Context, tx pgx.Tx, p staged) (outcome, error) {
	if p.claim != nil {
		if err := p.claim.CompleteWithinTx(ctx, tx); err != nil {
			return outcome{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return outcome{}, err
	}
	if len(p.events) != 0 {
		if err := p.root.AcceptCommitted(p.events); err != nil {
			return outcome{}, err
		}
	}
	return p.result, nil
}
func rollback(ctx context.Context, tx pgx.Tx) {
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	_ = tx.Rollback(cleanup)
}
func execute(ctx context.Context, pool *pgxpool.Pool, store es.Store, s scope, c command, auth authorize, claim *es.TimerClaim, recovering bool) (delivery, error) {
	if ctx == nil || pool == nil {
		return delivery{}, es.ErrInvalidEvent
	}
	ctx, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return delivery{}, err
	}
	defer rollback(ctx, tx)
	p, err := stage(ctx, tx, store, s, c, auth, claim, recovering)
	if err != nil {
		return delivery{}, err
	}
	o, err := finish(ctx, tx, p)
	if err != nil {
		return delivery{}, err
	}
	return delivery{outcome: o, Raw: append([]byte(nil), p.raw...)}, nil
}
