// Package observe provides optional, bounded observations composed from existing
// event-sourcing results. It performs no domain operation or infrastructure I/O.
package observe

import "time"

// Operation identifies one selected logical API invocation.
type Operation uint8

const (
	OpAppend Operation = iota + 1
	OpIntegrationAppend
	OpReceiptInsert
	OpStreamRead
	OpReplayPage
	OpSnapshotSave
	OpSnapshotRestore
	OpProjectionPage
	OpProjectionSweep
	OpProjectionCatchUp
	OpShadowReplay
	OpReactorTick
	OpReactorRedrive
	OpReactorResume
	OpTimerSchedule
	OpTimerCancel
	OpTimerReschedule
	OpTimerRedrive
	OpTimerClaim
	OpTimerComplete
	OpTimerRenew
	OpTimerFail
	OpInboxClaim
	OpInboxRead
	OpInboxComplete
	OpTxFinish
	OpTxReconcile
)

// Outcome is a fixed, operation-specific observation result, not an audit record.
type Outcome uint8

const (
	OutcomeStaged Outcome = iota + 1
	OutcomeConflict
	OutcomeError
	OutcomeOK
	OutcomeComplete
	OutcomeMore
	OutcomeSnapshotUsed
	OutcomeSnapshotFallback
	OutcomeCommitted
	OutcomeCaughtUp
	OutcomeBudgetExhausted
	OutcomeAcknowledged
	OutcomeRetryScheduled
	OutcomeDeadLettered
	OutcomeQuarantined
	OutcomeNoDue
	OutcomeLeaseLost
	OutcomeNotEligible
	OutcomeClaimed
	OutcomeDuplicate
	OutcomeInconsistent
	OutcomeFound
	OutcomeNotVisible
	OutcomeRolledBack
	OutcomeUnknown
)

// String returns the fixed operation label, or an empty string for an invalid value.
func (o Operation) String() string {
	switch o {
	case OpAppend:
		return "append"
	case OpIntegrationAppend:
		return "integration_append"
	case OpReceiptInsert:
		return "receipt_insert"
	case OpStreamRead:
		return "stream_read"
	case OpReplayPage:
		return "replay_page"
	case OpSnapshotSave:
		return "snapshot_save"
	case OpSnapshotRestore:
		return "snapshot_restore"
	case OpProjectionPage:
		return "projection_page"
	case OpProjectionSweep:
		return "projection_sweep"
	case OpProjectionCatchUp:
		return "projection_catchup"
	case OpShadowReplay:
		return "shadow_replay"
	case OpReactorTick:
		return "reactor_tick"
	case OpReactorRedrive:
		return "reactor_redrive"
	case OpReactorResume:
		return "reactor_resume"
	case OpTimerSchedule:
		return "timer_schedule"
	case OpTimerCancel:
		return "timer_cancel"
	case OpTimerReschedule:
		return "timer_reschedule"
	case OpTimerRedrive:
		return "timer_redrive"
	case OpTimerClaim:
		return "timer_claim"
	case OpTimerComplete:
		return "timer_complete"
	case OpTimerRenew:
		return "timer_renew"
	case OpTimerFail:
		return "timer_fail"
	case OpInboxClaim:
		return "inbox_claim"
	case OpInboxRead:
		return "inbox_read"
	case OpInboxComplete:
		return "inbox_complete"
	case OpTxFinish:
		return "tx_finish"
	case OpTxReconcile:
		return "tx_reconcile"
	}
	return ""
}

// String returns the fixed outcome label, or an empty string for an invalid value.
func (o Outcome) String() string {
	switch o {
	case OutcomeStaged:
		return "staged"
	case OutcomeConflict:
		return "conflict"
	case OutcomeError:
		return "error"
	case OutcomeOK:
		return "ok"
	case OutcomeComplete:
		return "complete"
	case OutcomeMore:
		return "more"
	case OutcomeSnapshotUsed:
		return "snapshot_used"
	case OutcomeSnapshotFallback:
		return "snapshot_fallback"
	case OutcomeCommitted:
		return "committed"
	case OutcomeCaughtUp:
		return "caught_up"
	case OutcomeBudgetExhausted:
		return "budget_exhausted"
	case OutcomeAcknowledged:
		return "acknowledged"
	case OutcomeRetryScheduled:
		return "retry_scheduled"
	case OutcomeDeadLettered:
		return "dead_lettered"
	case OutcomeQuarantined:
		return "quarantined"
	case OutcomeNoDue:
		return "no_due"
	case OutcomeLeaseLost:
		return "lease_lost"
	case OutcomeNotEligible:
		return "not_eligible"
	case OutcomeClaimed:
		return "claimed"
	case OutcomeDuplicate:
		return "duplicate"
	case OutcomeInconsistent:
		return "inconsistent"
	case OutcomeFound:
		return "found"
	case OutcomeNotVisible:
		return "not_visible"
	case OutcomeRolledBack:
		return "rolled_back"
	case OutcomeUnknown:
		return "unknown"
	}
	return ""
}

// Deltas contains only numeric observed work, never identities or payloads.
// Fields not allowed by the chosen operation/outcome must be zero.
type Deltas struct {
	EventsStaged, IntegrationIntentsStaged, EventsRead                       int64
	ReplayEvents, ReplayPayloadBytes, SnapshotRejected                       int64
	ProjectionEvents, ReactorSeedScanned, ReactorSeedInserted, ReactorClaims int64
}

// Stamp is a process-local opaque start instant. Its zero value is invalid.
type Stamp struct{ start time.Time }

// Observation is an immutable value. Its zero value is invalid.
type Observation struct {
	op       Operation
	outcome  Outcome
	duration time.Duration
	deltas   Deltas
}

// Values returns copies of the sanitized values, not a wall-clock timestamp.
func (o Observation) Values() (Operation, Outcome, time.Duration, Deltas) {
	return o.op, o.outcome, o.duration, o.deltas
}

// Recorder is an immutable, copy-safe recorder. The zero value is disabled.
// A nonnil sink must be trusted, bounded, in-memory and concurrency-safe.
type Recorder struct{ sink func(Observation) }

// NewRecorder selects the caller-owned sink. A nil sink disables recording.
func NewRecorder(sink func(Observation)) Recorder { return Recorder{sink: sink} }

// Enabled reports whether a sink was supplied, without accessing a clock.
func (r Recorder) Enabled() bool { return r.sink != nil }

// Start captures the monotonic start of the chosen operation when enabled.
func (r Recorder) Start() Stamp {
	if !r.Enabled() {
		return Stamp{}
	}
	return Stamp{start: time.Now()}
}

// Capture validates the complete observation and measures elapsed time. It
// never calls the sink; it can be used inside a transaction or active lease.
// The caller pairs the stamp once with the selected operation's actual result.
func (r Recorder) Capture(start Stamp, op Operation, outcome Outcome, deltas Deltas) Observation {
	if !r.Enabled() || start.start.IsZero() || !validPair(op, outcome) || !validDeltas(op, outcome, deltas) {
		return Observation{}
	}
	elapsed := time.Since(start.start)
	if elapsed < 0 {
		return Observation{}
	}
	return Observation{op: op, outcome: outcome, duration: elapsed, deltas: deltas}
}

// Emit publishes a valid captured value synchronously. The caller MUST call
// it only after the enclosing physical transaction and lease-sensitive path
// have ended (or an ambiguous handle has been discarded). No sink retry or
// error propagation; a sink panic is contained. A blocking sink cannot be
// preempted. No context, queue, or goroutine is retained by this package.
func (r Recorder) Emit(o Observation) {
	if !r.Enabled() || o.op == 0 {
		return
	}
	defer func() { _ = recover() }()
	r.sink(o)
}

func validPair(op Operation, outcome Outcome) bool {
	switch op {
	case OpAppend, OpIntegrationAppend, OpSnapshotSave, OpTimerSchedule, OpTimerCancel, OpTimerReschedule, OpTimerRedrive:
		return outcome == OutcomeStaged || outcome == OutcomeConflict || outcome == OutcomeError
	case OpReceiptInsert, OpInboxComplete:
		return outcome == OutcomeStaged || outcome == OutcomeError
	case OpStreamRead, OpProjectionSweep:
		return outcome == OutcomeOK || outcome == OutcomeError
	case OpReplayPage:
		return outcome == OutcomeComplete || outcome == OutcomeMore || outcome == OutcomeError
	case OpSnapshotRestore:
		return outcome == OutcomeSnapshotUsed || outcome == OutcomeSnapshotFallback || outcome == OutcomeError
	case OpProjectionPage:
		return outcome == OutcomeCommitted || outcome == OutcomeError
	case OpProjectionCatchUp, OpShadowReplay:
		return outcome == OutcomeCaughtUp || outcome == OutcomeBudgetExhausted || outcome == OutcomeError
	case OpReactorTick:
		return outcome == OutcomeAcknowledged || outcome == OutcomeRetryScheduled || outcome == OutcomeDeadLettered || outcome == OutcomeQuarantined || outcome == OutcomeNoDue || outcome == OutcomeLeaseLost || outcome == OutcomeError
	case OpReactorRedrive, OpReactorResume:
		return outcome == OutcomeStaged || outcome == OutcomeNotEligible || outcome == OutcomeError
	case OpTimerClaim:
		return outcome == OutcomeClaimed || outcome == OutcomeNoDue || outcome == OutcomeLeaseLost || outcome == OutcomeError
	case OpTimerComplete:
		return outcome == OutcomeStaged || outcome == OutcomeLeaseLost || outcome == OutcomeError
	case OpTimerRenew:
		return outcome == OutcomeCommitted || outcome == OutcomeLeaseLost || outcome == OutcomeError
	case OpTimerFail:
		return outcome == OutcomeRetryScheduled || outcome == OutcomeDeadLettered || outcome == OutcomeLeaseLost || outcome == OutcomeError
	case OpInboxClaim:
		return outcome == OutcomeStaged || outcome == OutcomeDuplicate || outcome == OutcomeConflict || outcome == OutcomeInconsistent || outcome == OutcomeError
	case OpInboxRead:
		return outcome == OutcomeFound || outcome == OutcomeNotVisible || outcome == OutcomeConflict || outcome == OutcomeInconsistent || outcome == OutcomeError
	case OpTxFinish:
		return outcome == OutcomeCommitted || outcome == OutcomeRolledBack || outcome == OutcomeUnknown
	case OpTxReconcile:
		return outcome == OutcomeFound || outcome == OutcomeNotVisible || outcome == OutcomeConflict || outcome == OutcomeError
	}
	return false
}

// Shape validation uses only values and existing result bounds. It neither
// asserts caller truth nor adds business limits. Pair validation runs first.
func validDeltas(op Operation, outcome Outcome, d Deltas) bool {
	if d.EventsStaged < 0 || d.IntegrationIntentsStaged < 0 || d.EventsRead < 0 ||
		d.ReplayEvents < 0 || d.ReplayPayloadBytes < 0 || d.SnapshotRejected < 0 ||
		d.ProjectionEvents < 0 || d.ReactorSeedScanned < 0 || d.ReactorSeedInserted < 0 || d.ReactorClaims < 0 {
		return false
	}
	rest := d
	switch op {
	case OpAppend:
		if outcome == OutcomeStaged {
			if d.EventsStaged == 0 {
				return false
			}
			rest.EventsStaged = 0
		}
	case OpIntegrationAppend:
		if outcome == OutcomeStaged {
			// Cap before multiplication; no overflow even for untrusted int64 input.
			if d.EventsStaged < 1 || d.EventsStaged > 256 || d.IntegrationIntentsStaged > 256 || d.IntegrationIntentsStaged > 64*d.EventsStaged {
				return false
			}
			rest.EventsStaged, rest.IntegrationIntentsStaged = 0, 0
		}
	case OpStreamRead:
		if outcome == OutcomeOK {
			rest.EventsRead = 0
		}
	case OpReplayPage:
		if outcome != OutcomeError {
			if d.ReplayEvents > 256 || (outcome == OutcomeMore && d.ReplayEvents == 0) || (d.ReplayEvents == 0 && d.ReplayPayloadBytes != 0) || d.ReplayPayloadBytes < d.ReplayEvents {
				return false
			}
			rest.ReplayEvents, rest.ReplayPayloadBytes = 0, 0
		}
	case OpSnapshotRestore:
		if outcome != OutcomeError {
			if d.SnapshotRejected > 16 || (outcome == OutcomeSnapshotUsed && d.SnapshotRejected > 15) {
				return false
			}
			rest.ReplayEvents, rest.SnapshotRejected = 0, 0
		}
	case OpProjectionPage:
		if outcome == OutcomeCommitted {
			if d.ProjectionEvents > 256 {
				return false
			}
			rest.ProjectionEvents = 0
		}
	case OpProjectionSweep, OpProjectionCatchUp, OpShadowReplay:
		// The returned prefix contains only acknowledged per-stream pages,
		// even on error. Do not discard it or infer an ambiguous last page.
		limit := int64(64 * 256)
		if op == OpProjectionCatchUp {
			limit *= 64
		}
		if op == OpShadowReplay {
			limit *= 1024
		}
		if d.ProjectionEvents > limit {
			return false
		}
		rest.ProjectionEvents = 0
	case OpReactorTick:
		if d.ReactorSeedScanned > 2048 || d.ReactorSeedInserted > 64 || d.ReactorSeedInserted > d.ReactorSeedScanned || d.ReactorClaims > 1 {
			return false
		}
		// Dead-lettering can also retire an exhausted retry without a lease.
		switch outcome {
		case OutcomeAcknowledged, OutcomeRetryScheduled:
			if d.ReactorClaims != 1 {
				return false
			}
		case OutcomeQuarantined, OutcomeNoDue:
			if d.ReactorClaims != 0 {
				return false
			}
		}
		rest.ReactorSeedScanned, rest.ReactorSeedInserted, rest.ReactorClaims = 0, 0, 0
	}
	return rest == (Deltas{})
}
