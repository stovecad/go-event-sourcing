package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
)

// The application supplies current authorization and holds any authority
// locks in this tx. Never derive scope or actor from a delivered message.
type authorize func(context.Context, pgx.Tx, scope, string) error

type outcome struct {
	State   state
	Version int64
	EventID int64
	Commit  string
	Kind    string
}

type staged struct {
	result outcome
	root   *es.AggregateRoot[state]
	events []es.EventEnvelope
	claim  *es.TimerClaim
}

func lockProcess(ctx context.Context, tx pgx.Tx, s scope, c command, auth authorize) error {
	if tx == nil || auth == nil || !c.valid(s) {
		return es.ErrInvalidEvent
	}
	if err := auth(ctx, tx, s, c.Actor); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", s.fence())
	return err
}

func lockHead(ctx context.Context, tx pgx.Tx, s scope) (int64, error) {
	var version int64
	err := tx.QueryRow(ctx, `SELECT head_version FROM es_stream_heads
WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 FOR UPDATE`,
		s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err == nil && version == 0 {
		return 0, inconsistent
	}
	return version, err
}

// The budget is total, not merely per page. The private root is never
// returned until a complete, contiguous stream has been reconstructed.
func restore(ctx context.Context, tx pgx.Tx, s scope, store es.Store) (*es.AggregateRoot[state], error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	root, err := newRoot(s, store)
	if err != nil {
		return nil, err
	}
	remainingEvents, remainingBytes := 256, int64(2<<20)
	for remainingEvents > 0 && remainingBytes > 0 {
		budget := es.AggregateReplayBudget{MaxEvents: min(32, remainingEvents), MaxEventBytes: min(64<<10, remainingBytes),
			MaxPageBytes: min(256<<10, remainingBytes), PageTimeout: time.Second}
		page, err := es.ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root, budget, nil)
		if err != nil {
			return nil, err
		}
		remainingEvents -= page.Applied
		remainingBytes -= page.PayloadBytes
		if page.Complete {
			// The public page API also accepts an existing head at zero.
			// This recipe does not. An empty replay is publishable only
			// when a single fresh statement observes neither head nor events.
			// A concurrent create visible here is conservatively rejected;
			// no lock or write is needed in a standalone read-only restore.
			if root.Version() == 0 {
				var exists bool
				err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM es_stream_heads
WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3)
OR EXISTS(SELECT 1 FROM es_stored_events
WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3)`,
					s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID).Scan(&exists)
				if err != nil {
					return nil, err
				}
				if exists {
					return nil, inconsistent
				}
			}
			v, err := root.State()
			if err != nil || v.Scope != s || !v.valid() {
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
	err := tx.QueryRow(ctx, `SELECT event_id,event_type,event_schema_version,
CASE WHEN octet_length(payload::text)<=65536 THEN payload ELSE NULL END,commit_id,command_id,actor_id
FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND stream_version=$4`,
		s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID, version).Scan(&e.EventID, &e.Type, &e.SchemaVersion, &e.Payload, &e.CommitID, &e.CommandID, &e.ActorID)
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
	return a.Target == b.Target && a.Type == b.Type && a.SchemaVersion == b.SchemaVersion &&
		bytes.Equal(a.Payload, b.Payload) && a.DueAt.Equal(b.DueAt) && a.MaxAttempts == b.MaxAttempts
}

// Call only after the process fence and stream head lock (or first append).
// Read original immutable generation, not the active generation.
func timerEvidence(ctx context.Context, tx pgx.Tx, s state) (string, error) {
	want, err := scheduled(s)
	if err != nil {
		return "", err
	}
	var got es.ScheduledCommand
	got.Target.OrganizationID = s.Scope.Key.OrganizationID
	var status string
	err = tx.QueryRow(ctx, `SELECT aggregate_type,aggregate_id,command_type,command_schema_version,payload,due_at,max_attempts,status
FROM es_timers WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4 FOR UPDATE`,
		s.Ref.Key.ProducerContext, s.Ref.Key.OrganizationID, s.Ref.Key.TimerID, s.Ref.Generation).
		Scan(&got.Target.AggregateType, &got.Target.AggregateID, &got.Type, &got.SchemaVersion, &got.Payload, &got.DueAt, &got.MaxAttempts, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", inconsistent
	}
	if err != nil {
		return "", err
	}
	if !sameCommand(got, want) {
		return "", inconsistent
	}
	return status, nil
}

func receipt(ctx context.Context, tx pgx.Tx, s scope, c command) (*outcome, error) {
	var actor, digest string
	var expected int64
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT actor_id,digest,original_expected_version,
CASE WHEN octet_length(outcome::text)<=65536 THEN outcome ELSE NULL END
FROM es_receipts WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND command_id=$4`,
		s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID, c.ID).Scan(&actor, &digest, &expected, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var o outcome
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if actor != c.Actor || digest != c.digest(s) || expected != c.Expected || d.Decode(&o) != nil ||
		o.State.Scope != s || !o.State.valid() || o.Kind != c.Kind || o.Version < 1 || o.EventID < 1 {
		return nil, inconsistent
	}
	return &o, nil
}

func commandEventExists(ctx context.Context, tx pgx.Tx, s scope, c command) (bool, error) {
	var exists bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM es_stored_events
WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND command_id=$4)`,
		s.Key.OrganizationID, s.Key.AggregateType, s.Key.AggregateID, c.ID).Scan(&exists)
	return exists, err
}

func validateReceipt(ctx context.Context, tx pgx.Tx, s scope, c command, o outcome, head int64) error {
	if head < o.Version {
		return inconsistent
	}
	ch, e, err := historical(ctx, tx, s, o.Version)
	if err != nil {
		return err
	}
	if e.EventID != o.EventID || ch.After != o.State {
		return inconsistent
	}
	if c.Kind == observe {
		exists, err := commandEventExists(ctx, tx, s, c)
		if err != nil {
			return err
		}
		if exists || o.Version != c.Expected || o.Commit != "" || c.Due != "" {
			return inconsistent
		}
	} else {
		want, err := transition(ch.Before, c.Kind, c.Ref, c.Due)
		if err != nil || want != o.State || o.Version-1 != c.Expected || ch.Kind != c.Kind ||
			o.Commit != c.commitID(s) || e.CommitID != o.Commit || e.CommandID != c.ID || e.ActorID != c.Actor {
			return inconsistent
		}
		if c.Kind == reschedule {
			if _, err := timerEvidence(ctx, tx, ch.Before); err != nil {
				return err
			}
		}
	}
	status, err := timerEvidence(ctx, tx, o.State)
	if err != nil {
		return err
	}
	if c.Kind == expire && status != "completed" {
		return inconsistent
	}
	return nil
}

// Reused by the command and recovery paths. Receipt is read FIRST after
// fresh authority and the same transaction fence; never use a replica or
// a REPEATABLE READ snapshot established before waiting for the fence.
func inspect(ctx context.Context, tx pgx.Tx, store es.Store, s scope, c command, auth authorize) (*outcome, int64, error) {
	if err := lockProcess(ctx, tx, s, c, auth); err != nil {
		return nil, 0, err
	}
	o, err := receipt(ctx, tx, s, c)
	if err != nil {
		return nil, 0, err
	}
	head, err := lockHead(ctx, tx, s)
	if err != nil {
		return nil, 0, err
	}
	if o != nil {
		root, err := restore(ctx, tx, s, store)
		if err != nil || root.Version() != head {
			return nil, 0, inconsistent
		}
		if err := validateReceipt(ctx, tx, s, c, *o, head); err != nil {
			return nil, 0, err
		}
		return o, head, nil
	}
	exists, err := commandEventExists(ctx, tx, s, c)
	if err != nil {
		return nil, 0, err
	}
	if exists {
		return nil, 0, inconsistent
	}
	return nil, head, nil
}

// Resolve after an unknown outcome in a fresh authorized READ COMMITTED tx.
// Nil is not permission to use an expired lease or change the expected input.
// A missing receipt with contradictory immutable generation evidence fails closed.
func recoverOutcome(ctx context.Context, tx pgx.Tx, store es.Store, s scope, c command, auth authorize) (*outcome, error) {
	o, head, err := inspect(ctx, tx, store, s, c, auth)
	if err != nil || o != nil {
		return o, err
	}
	root, err := restore(ctx, tx, s, store)
	if err != nil || root.Version() != head {
		return nil, inconsistent
	}
	if head != c.Expected || (head == 0 && c.Kind != start) {
		return nil, es.ErrVersionConflict
	}
	before, err := root.State()
	if err != nil {
		return nil, err
	}
	if _, err := transition(before, c.Kind, c.Ref, c.Due); err != nil {
		return nil, err
	}
	if c.Kind == expire || c.Kind == confirm || c.Kind == reschedule {
		status, err := timerEvidence(ctx, tx, before)
		if err != nil {
			return nil, err
		}
		if status == "completed" || status == "cancelled" || status == "superseded" || (c.Kind == expire && status == "dead") {
			return nil, inconsistent
		}
	}
	if c.Kind == start || c.Kind == reschedule {
		ref := s.timer()
		if c.Kind == reschedule {
			if c.Ref.Generation == math.MaxInt64 {
				return nil, es.ErrInvalidEvent
			}
			ref.Generation = c.Ref.Generation + 1
		}
		var exists bool
		err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM es_timers
WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4)`,
			ref.Key.ProducerContext, ref.Key.OrganizationID, ref.Key.TimerID, ref.Generation).Scan(&exists)
		if err != nil {
			return nil, err
		}
		if exists {
			return nil, inconsistent
		}
	}
	return nil, nil
}

// stage uses only the caller's transaction. Every error requires FULL rollback,
// including validation errors which leave SQL usable. Do not commit on error.
func stage(ctx context.Context, tx pgx.Tx, store es.Store, s scope, c command, auth authorize, claim *es.TimerClaim) (staged, error) {
	o, head, err := inspect(ctx, tx, store, s, c, auth)
	if err != nil {
		return staged{}, err
	}
	if o != nil {
		return staged{result: *o}, nil
	}
	if head != c.Expected || (head == 0 && c.Kind != start) {
		return staged{}, es.ErrVersionConflict
	}
	root, err := restore(ctx, tx, s, store)
	if err != nil {
		return staged{}, err
	}
	if root.Version() != head {
		return staged{}, es.ErrVersionConflict
	}
	before, err := root.State()
	if err != nil {
		return staged{}, err
	}
	after, err := transition(before, c.Kind, c.Ref, c.Due)
	if err != nil {
		return staged{}, err
	}
	if c.Kind == expire {
		want, err := scheduled(before)
		if err != nil || claim == nil || claim.Ref() != c.Ref || claim.CommandID() != c.ID || !sameCommand(claim.Command(), want) {
			return staged{}, inconsistent
		}
	} else if claim != nil {
		return staged{}, es.ErrInvalidEvent
	}
	result := staged{root: root, claim: claim, result: outcome{State: after, Version: head, Kind: c.Kind}}
	if c.Kind == observe {
		ch, e, err := historical(ctx, tx, s, head)
		if err != nil {
			return staged{}, err
		}
		if ch.After != after || e.EventID < 1 {
			return staged{}, inconsistent
		}
		// Same evidence as duplicate recovery: the retained generation
		// must exist and its immutable command must match. Its status
		// need not be active, and Observe never changes a timer.
		if _, err := timerEvidence(ctx, tx, after); err != nil {
			return staged{}, err
		}
		result.result.EventID = e.EventID
	} else {
		event, err := codec.Encode(change{Kind: c.Kind, Before: before, After: after})
		if err != nil {
			return staged{}, err
		}
		if err := root.Record(event); err != nil {
			return staged{}, err
		}
		meta := es.EventMetadata{CommitID: c.commitID(s), CommandID: c.ID, ActorID: c.Actor}
		events, _, err := es.AppendAggregatePendingWithIntegrationWithinTx(ctx, tx, store, root, meta, mapping(s))
		if err != nil {
			return staged{}, err
		}
		result.events = events
		result.result.Version, result.result.EventID, result.result.Commit = events[0].StreamVersion, events[0].EventID, meta.CommitID

		// Append FIRST: a missing head SELECT locks no row. Timer locks are
		// only taken after canonical stream CAS has acquired the head.
		switch c.Kind {
		case start, reschedule:
			cmd, err := scheduled(after)
			if err != nil {
				return staged{}, err
			}
			var ref es.TimerRef
			if c.Kind == start {
				ref, err = es.ScheduleTimerWithinTx(ctx, tx, after.Ref.Key, cmd)
			} else {
				if _, err := timerEvidence(ctx, tx, before); err != nil {
					return staged{}, err
				}
				ref, err = es.RescheduleTimerWithinTx(ctx, tx, before.Ref, cmd)
			}
			if err != nil {
				return staged{}, err
			}
			if ref != after.Ref {
				return staged{}, inconsistent
			}
		case confirm:
			if _, err := timerEvidence(ctx, tx, before); err != nil {
				return staged{}, err
			}
			if err := es.CancelTimerWithinTx(ctx, tx, before.Ref); err != nil {
				return staged{}, err
			}
		case expire:
			status, err := timerEvidence(ctx, tx, before)
			if err != nil {
				return staged{}, err
			}
			if status == "completed" {
				return staged{}, inconsistent
			}
		}
	}
	raw, err := json.Marshal(result.result)
	if err != nil {
		return staged{}, err
	}
	err = store.InsertReceiptWithinTx(ctx, tx, es.Receipt{Key: s.Key, CommandID: c.ID, ActorID: c.Actor,
		CanonicalDigest: c.digest(s), OriginalExpectedVersion: es.ExpectedVersion(c.Expected), Outcome: raw})
	if err != nil {
		return staged{}, err
	}
	return result, nil
}

// This is application code, not a library transaction engine. A lost fence
// or COMMIT error returns no result. Discard the entire private root on any
// uncertain outcome; resolve the original receipt in a new authorized tx.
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
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = tx.Rollback(cleanup)
}

func execute(ctx context.Context, pool *pgxpool.Pool, store es.Store, s scope, c command, auth authorize, claim *es.TimerClaim) (outcome, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return outcome{}, err
	}
	defer rollback(ctx, tx)
	p, err := stage(ctx, tx, store, s, c, auth, claim)
	if err != nil {
		return outcome{}, err
	}
	return finish(ctx, tx, p)
}
