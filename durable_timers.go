package eventsourcing

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrTimerConflict  = errors.New("eventsourcing: timer generation is unavailable")
	ErrTimerLeaseLost = errors.New("eventsourcing: timer lease is no longer owned")
)

// TimerKey is a trusted producer/tenant scope, not authorization.
type TimerKey struct {
	ProducerContext, OrganizationID, TimerID string
}

// TimerRef identifies an immutable generation, never an attempt or lease.
type TimerRef struct {
	Key        TimerKey
	Generation int64
}

// ScheduledCommand is an application-owned command contract, not an event.
// The application validates its semantics and authorizes its execution.
type ScheduledCommand struct {
	Target        AggregateKey
	Type          string
	SchemaVersion int
	Payload       json.RawMessage
	DueAt         time.Time
	MaxAttempts   int
}

func validTimerKey(k TimerKey) bool {
	return validIntegrationName(k.ProducerContext) && validIntegrationName(k.OrganizationID) && validIntegrationName(k.TimerID)
}

func validTimerRef(ref TimerRef) bool {
	return validTimerKey(ref.Key) && ref.Generation > 0
}

func normalizeTimerCommand(k TimerKey, cmd ScheduledCommand) (ScheduledCommand, error) {
	if cmd.MaxAttempts == 0 {
		cmd.MaxAttempts = 5
	}
	cmd.DueAt = cmd.DueAt.UTC()
	if !validTimerKey(k) || cmd.Target.OrganizationID != k.OrganizationID ||
		!validIntegrationName(cmd.Target.AggregateType) || !validIntegrationName(cmd.Target.AggregateID) ||
		!validIntegrationName(cmd.Type) || cmd.SchemaVersion < 1 || cmd.SchemaVersion > math.MaxInt32 ||
		len(cmd.Payload) < 1 || len(cmd.Payload) > 64<<10 || !utf8.Valid(cmd.Payload) || !json.Valid(cmd.Payload) ||
		cmd.DueAt.IsZero() || cmd.DueAt.Year() < 1 || cmd.DueAt.Year() > 9999 || cmd.DueAt.Nanosecond()%1000 != 0 ||
		cmd.MaxAttempts < 1 || cmd.MaxAttempts > 32 {
		return ScheduledCommand{}, ErrInvalidEvent
	}
	return cmd, nil
}

func timerCommandID(ref TimerRef) string {
	k := ref.Key
	input := fmt.Sprintf("stovecad/timer-command/v1/%d:%s/%d:%s/%d:%s/%d",
		len(k.ProducerContext), k.ProducerContext, len(k.OrganizationID), k.OrganizationID, len(k.TimerID), k.TimerID, ref.Generation)
	digest := sha256.Sum256([]byte(input))
	return "sc-es-timer-v1-" + hex.EncodeToString(digest[:])
}

func insertTimer(ctx context.Context, tx pgx.Tx, ref TimerRef, cmd ScheduledCommand) error {
	k := ref.Key
	tag, err := tx.Exec(ctx, `INSERT INTO es_timers
 (producer_context,org_id,timer_id,generation,aggregate_type,aggregate_id,command_type,command_schema_version,payload,due_at,next_attempt_at,max_attempts)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$10,$11)`,
		k.ProducerContext, k.OrganizationID, k.TimerID, ref.Generation, cmd.Target.AggregateType, cmd.Target.AggregateID,
		cmd.Type, cmd.SchemaVersion, []byte(cmd.Payload), cmd.DueAt, cmd.MaxAttempts)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && (pgErr.ConstraintName == "es_timers_pkey" || pgErr.ConstraintName == "es_timers_active_idx") {
			return ErrTimerConflict
		}
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrTimerConflict
	}
	return nil
}

// ScheduleTimerWithinTx creates generation one. The caller owns authorization,
// the receipt, transaction and physical COMMIT. Roll back on EVERY error.
func ScheduleTimerWithinTx(ctx context.Context, tx pgx.Tx, key TimerKey, cmd ScheduledCommand) (TimerRef, error) {
	cmd, err := normalizeTimerCommand(key, cmd)
	if err != nil || tx == nil {
		return TimerRef{}, ErrInvalidEvent
	}
	ref := TimerRef{Key: key, Generation: 1}
	if err := insertTimer(ctx, tx, ref, cmd); err != nil {
		return TimerRef{}, err
	}
	return ref, nil
}

func changeTimerGeneration(ctx context.Context, tx pgx.Tx, ref TimerRef, status string) error {
	if tx == nil || !validTimerRef(ref) {
		return ErrInvalidEvent
	}
	k := ref.Key
	tag, err := tx.Exec(ctx, `UPDATE es_timers SET status=$5,lease_token=NULL,lease_until=NULL,updated_at=clock_timestamp()
 WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4 AND status IN ('pending','inflight','dead')`,
		k.ProducerContext, k.OrganizationID, k.TimerID, ref.Generation, status)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrTimerConflict
	}
	return nil
}

// CancelTimerWithinTx invalidates a generation, including any outstanding
// lease. It cannot reverse a committed command or revoke a remote effect.
func CancelTimerWithinTx(ctx context.Context, tx pgx.Tx, ref TimerRef) error {
	return changeTimerGeneration(ctx, tx, ref, "cancelled")
}

// RescheduleTimerWithinTx retains the old generation and atomically inserts
// a new one. A failure MUST roll back the entire caller transaction.
func RescheduleTimerWithinTx(ctx context.Context, tx pgx.Tx, ref TimerRef, cmd ScheduledCommand) (TimerRef, error) {
	cmd, err := normalizeTimerCommand(ref.Key, cmd)
	if err != nil || tx == nil || !validTimerRef(ref) {
		return TimerRef{}, ErrInvalidEvent
	}
	if ref.Generation == math.MaxInt64 {
		return TimerRef{}, ErrTimerConflict
	}
	if err := changeTimerGeneration(ctx, tx, ref, "superseded"); err != nil {
		return TimerRef{}, err
	}
	next := TimerRef{Key: ref.Key, Generation: ref.Generation + 1}
	if err := insertTimer(ctx, tx, next, cmd); err != nil {
		return TimerRef{}, err
	}
	return next, nil
}

// RequeueDeadTimerWithinTx is an authorized operator action on the same
// immutable command identity. The caller must record its audit and receipt
// and reconcile any inconsistent reserved command receipt before redrive.
func RequeueDeadTimerWithinTx(ctx context.Context, tx pgx.Tx, ref TimerRef) error {
	if tx == nil || !validTimerRef(ref) {
		return ErrInvalidEvent
	}
	k := ref.Key
	tag, err := tx.Exec(ctx, `UPDATE es_timers SET status='pending',attempts=0,next_attempt_at=GREATEST(due_at,clock_timestamp()),
 lease_token=NULL,lease_until=NULL,updated_at=clock_timestamp()
 WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4 AND status='dead'`,
		k.ProducerContext, k.OrganizationID, k.TimerID, ref.Generation)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrTimerConflict
	}
	return nil
}

// TimerWorker is configured by a trusted application. It owns no loop,
// handler, scheduler service, or domain transaction.
type TimerWorker struct {
	ProducerContext, OrganizationID    string
	LeaseDuration, RetryBase, RetryMax time.Duration
}

func (w TimerWorker) configured() (TimerWorker, error) {
	if w.LeaseDuration == 0 {
		w.LeaseDuration = 30 * time.Second
	}
	if w.RetryBase == 0 {
		w.RetryBase = time.Second
	}
	if w.RetryMax == 0 {
		w.RetryMax = time.Minute
	}
	if !validIntegrationName(w.ProducerContext) || !validIntegrationName(w.OrganizationID) ||
		w.LeaseDuration < time.Millisecond || w.LeaseDuration > time.Hour ||
		w.RetryBase < time.Millisecond || w.RetryMax < w.RetryBase || w.RetryMax > time.Hour ||
		w.LeaseDuration%time.Millisecond != 0 || w.RetryBase%time.Millisecond != 0 || w.RetryMax%time.Millisecond != 0 {
		return TimerWorker{}, ErrInvalidEvent
	}
	return w, nil
}

// TimerClaim is returned only after the claim transaction commits. It is not
// an authorization credential. The command and scope are immutable.
type TimerClaim struct {
	pool    *pgxpool.Pool
	worker  TimerWorker
	ref     TimerRef
	command ScheduledCommand
	attempt int
	token   string
}

func (c *TimerClaim) Ref() TimerRef {
	if c == nil {
		return TimerRef{}
	}
	return c.ref
}

func (c *TimerClaim) Command() ScheduledCommand {
	if c == nil {
		return ScheduledCommand{}
	}
	cmd := c.command
	cmd.Payload = append(json.RawMessage(nil), cmd.Payload...)
	return cmd
}

func (c *TimerClaim) Attempt() int {
	if c == nil {
		return 0
	}
	return c.attempt
}

// CommandID is stable across claims/redrive of this generation. The caller
// reserves this namespace and uses its existing scoped command receipt.
func (c *TimerClaim) CommandID() string {
	if c == nil || !validTimerRef(c.ref) {
		return ""
	}
	return timerCommandID(c.ref)
}

func (c *TimerClaim) valid() bool {
	return c != nil && c.pool != nil && validTimerRef(c.ref) && len(c.token) == 32 &&
		c.attempt >= 1 && c.attempt <= c.command.MaxAttempts
}

// ClaimDue touches at most 64 exhausted leases and claims at most one timer.
// This is not a bound on database scan cost or wall time; use a deadline.
// An ambiguous COMMIT returns no handle and must not dispatch a command.
func (w TimerWorker) ClaimDue(ctx context.Context, pool *pgxpool.Pool) (*TimerClaim, error) {
	return w.claimDue(ctx, pool, func(ctx context.Context, tx pgx.Tx) error { return tx.Commit(ctx) })
}

func sweepTimerLeases(ctx context.Context, tx pgx.Tx, w TimerWorker) error {
	rows, err := tx.Query(ctx, `SELECT timer_id,generation FROM es_timers
 WHERE producer_context=$1 AND org_id=$2 AND status='inflight' AND attempts=max_attempts AND lease_until<=statement_timestamp()
 ORDER BY lease_until,timer_id,generation LIMIT 64 FOR UPDATE SKIP LOCKED`, w.ProducerContext, w.OrganizationID)
	if err != nil {
		return err
	}
	var ids []string
	var gens []int64
	for rows.Next() {
		var id string
		var gen int64
		if err := rows.Scan(&id, &gen); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
		gens = append(gens, gen)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}
	tag, err := tx.Exec(ctx, `WITH tick AS MATERIALIZED (SELECT clock_timestamp() AS now)
 UPDATE es_timers t SET status='dead',lease_token=NULL,lease_until=NULL,last_error_code='lease_exhausted',updated_at=tick.now
 FROM tick,unnest($3::text[],$4::bigint[]) AS selected(timer_id,generation)
 WHERE t.producer_context=$1 AND t.org_id=$2 AND t.timer_id=selected.timer_id AND t.generation=selected.generation
 AND t.status='inflight' AND t.attempts=t.max_attempts AND t.lease_until<=tick.now`, w.ProducerContext, w.OrganizationID, ids, gens)
	if err != nil {
		return err
	}
	if tag.RowsAffected() > int64(len(ids)) {
		return ErrTimerLeaseLost
	}
	return nil
}

func (w TimerWorker) claimDue(ctx context.Context, pool *pgxpool.Pool, commit func(context.Context, pgx.Tx) error) (*TimerClaim, error) {
	w, err := w.configured()
	if err != nil || pool == nil {
		return nil, ErrInvalidEvent
	}
	token, err := newReactorLeaseToken()
	if err != nil {
		return nil, err
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, err
	}
	defer rollbackOwnedTx(ctx, tx)
	if err := sweepTimerLeases(ctx, tx, w); err != nil {
		return nil, err
	}
	ref := TimerRef{Key: TimerKey{ProducerContext: w.ProducerContext, OrganizationID: w.OrganizationID}}
	err = tx.QueryRow(ctx, `SELECT timer_id,generation FROM es_timers
 WHERE producer_context=$1 AND org_id=$2 AND due_at<=statement_timestamp() AND attempts<max_attempts
 AND ((status='pending' AND next_attempt_at<=statement_timestamp()) OR (status='inflight' AND lease_until<=statement_timestamp()))
 ORDER BY CASE WHEN status='pending' THEN next_attempt_at ELSE lease_until END,timer_id,generation
 LIMIT 1 FOR UPDATE SKIP LOCKED`, w.ProducerContext, w.OrganizationID).Scan(&ref.Key.TimerID, &ref.Generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, commit(ctx, tx)
	}
	if err != nil {
		return nil, err
	}
	cmd := ScheduledCommand{Target: AggregateKey{OrganizationID: w.OrganizationID}}
	var attempt int
	var payload []byte
	err = tx.QueryRow(ctx, `WITH tick AS MATERIALIZED (SELECT clock_timestamp() AS now)
 UPDATE es_timers t SET status='inflight',attempts=attempts+1,lease_token=$5,
 lease_until=tick.now+($6::bigint * interval '1 millisecond'),updated_at=tick.now
 FROM tick WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4
 AND due_at<=tick.now AND attempts<max_attempts
 AND ((status='pending' AND next_attempt_at<=tick.now) OR (status='inflight' AND lease_until<=tick.now))
 RETURNING aggregate_type,aggregate_id,command_type,command_schema_version,payload,due_at,max_attempts,attempts`,
		w.ProducerContext, w.OrganizationID, ref.Key.TimerID, ref.Generation, token, w.LeaseDuration.Milliseconds()).
		Scan(&cmd.Target.AggregateType, &cmd.Target.AggregateID, &cmd.Type, &cmd.SchemaVersion, &payload, &cmd.DueAt, &cmd.MaxAttempts, &attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrTimerLeaseLost
	}
	if err != nil {
		return nil, err
	}
	cmd.Payload = json.RawMessage(payload)
	cmd, err = normalizeTimerCommand(ref.Key, cmd)
	if err != nil || !validTimerRef(ref) || attempt < 1 || attempt > cmd.MaxAttempts {
		return nil, ErrInvalidEvent
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := commit(ctx, tx); err != nil {
		return nil, err
	}
	return &TimerClaim{pool: pool, worker: w, ref: ref, command: cmd, attempt: attempt, token: token}, nil
}

// lockTimerClaim deliberately does not check lease time before waiting for
// the row lock. Every subsequent transition uses one fresh DB time sample.
func (c *TimerClaim) lockTimerClaim(ctx context.Context, tx pgx.Tx) error {
	if !c.valid() || tx == nil {
		return ErrInvalidEvent
	}
	k := c.ref.Key
	var one int
	err := tx.QueryRow(ctx, `SELECT 1 FROM es_timers WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4 FOR UPDATE`,
		k.ProducerContext, k.OrganizationID, k.TimerID, c.ref.Generation).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrTimerLeaseLost
	}
	return err
}

// CompleteWithinTx MUST be the last mutation before the caller's physical
// COMMIT, in the same transaction as fresh authority, command serialization,
// domain writes, Append and Receipt. Roll back everything on ANY error.
// Validity linearizes at the locked DB time sample, not the COMMIT timestamp.
func (c *TimerClaim) CompleteWithinTx(ctx context.Context, tx pgx.Tx) error {
	if err := c.lockTimerClaim(ctx, tx); err != nil {
		return err
	}
	k := c.ref.Key
	tag, err := tx.Exec(ctx, `WITH tick AS MATERIALIZED (SELECT clock_timestamp() AS now)
 UPDATE es_timers SET status='completed',lease_token=NULL,lease_until=NULL,last_error_code='',updated_at=tick.now
 FROM tick WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4
 AND status='inflight' AND lease_token=$5 AND lease_until>tick.now AND due_at<=tick.now`,
		k.ProducerContext, k.OrganizationID, k.TimerID, c.ref.Generation, c.token)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrTimerLeaseLost
	}
	return nil
}

// Renew extends only the still-live token, never resurrecting an expired
// lease. An ambiguous COMMIT is not a confirmed renewal.
func (c *TimerClaim) Renew(ctx context.Context) error {
	if !c.valid() {
		return ErrInvalidEvent
	}
	tx, err := c.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer rollbackOwnedTx(ctx, tx)
	if err := c.lockTimerClaim(ctx, tx); err != nil {
		return err
	}
	k := c.ref.Key
	tag, err := tx.Exec(ctx, `WITH tick AS MATERIALIZED (SELECT clock_timestamp() AS now)
 UPDATE es_timers SET lease_until=GREATEST(lease_until,tick.now+($6::bigint * interval '1 millisecond')),updated_at=tick.now
 FROM tick WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4
 AND status='inflight' AND lease_token=$5 AND lease_until>tick.now`,
		k.ProducerContext, k.OrganizationID, k.TimerID, c.ref.Generation, c.token, c.worker.LeaseDuration.Milliseconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrTimerLeaseLost
	}
	return tx.Commit(ctx)
}

// Fail records a bounded retry or dead state for a live claim. Call only
// after definitive rollback of failed domain work; never infer rollback from
// an ambiguous command COMMIT. Errors do not confirm an outcome.
func (c *TimerClaim) Fail(ctx context.Context) (bool, error) {
	if !c.valid() {
		return false, ErrInvalidEvent
	}
	tx, err := c.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, err
	}
	defer rollbackOwnedTx(ctx, tx)
	if err := c.lockTimerClaim(ctx, tx); err != nil {
		return false, err
	}
	k := c.ref.Key
	delay := (Reactor{RetryBase: c.worker.RetryBase, RetryMax: c.worker.RetryMax}).retryDelay(c.attempt)
	var status string
	err = tx.QueryRow(ctx, `WITH tick AS MATERIALIZED (SELECT clock_timestamp() AS now)
 UPDATE es_timers SET status=CASE WHEN attempts=max_attempts THEN 'dead' ELSE 'pending' END,
 lease_token=NULL,lease_until=NULL,next_attempt_at=GREATEST(due_at,tick.now+($6::bigint * interval '1 millisecond')),
 last_error_code='handler_failure',updated_at=tick.now
 FROM tick WHERE producer_context=$1 AND org_id=$2 AND timer_id=$3 AND generation=$4
 AND status='inflight' AND lease_token=$5 AND lease_until>tick.now RETURNING status`,
		k.ProducerContext, k.OrganizationID, k.TimerID, c.ref.Generation, c.token, delay.Milliseconds()).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrTimerLeaseLost
	}
	if err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return status == "dead", nil
}
