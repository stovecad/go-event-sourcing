package esbench

import (
	"context"
	"errors"
	"time"
)

// These are deliberately internal test seams, with no production adapter or
// CLI path. A nil error means a fake step acknowledged completion, not a
// verified host, database, binary, sample, or performance verdict.
// Future real adapters must honor context and return only after child reap;
// this synchronous driver cannot forcibly terminate an uncooperative adapter.
type planningExecutor interface {
	preflight(context.Context) error
	build(context.Context) error
	guardSession(context.Context, int) error
	slot(context.Context, plannedSlot) error
	cleanupSession(context.Context, int) error
	cleanupBuild(context.Context) error
}

type executionState string

const (
	statePlanned            executionState = "planned"
	statePreflight          executionState = "preflight"
	stateBuild              executionState = "building"
	stateGuard              executionState = "guarding"
	stateWarmup             executionState = "warming"
	stateMeasure            executionState = "measuring"
	stateCleanupSession     executionState = "cleaning_session"
	stateCleanupBuild       executionState = "cleaning_build"
	stateSimulated          executionState = "simulated"
	stateInvalid            executionState = "invalid"
	stateFailed             executionState = "failed"
	stateCanceled           executionState = "canceled"
	stateTimedOut           executionState = "timed_out"
	stateCleanupUnconfirmed executionState = "cleanup_unconfirmed"
)

type simulationReport struct {
	State          executionState
	Failure        executionState
	Trace          []executionState
	Warmups        int
	MeasuredSlots  int
	CleanupPending bool
	// Even a completed simulation is not actual execution or a sample.
	ExecutionStatus string
}

type deadlineFactory func(context.Context, time.Duration) (context.Context, context.CancelFunc)

func failureState(ctx context.Context, err error) executionState {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded):
		return stateTimedOut
	case errors.Is(ctx.Err(), context.Canceled), errors.Is(err, context.Canceled):
		return stateCanceled
	case err != nil:
		return stateFailed
	default:
		return ""
	}
}

// Cleanup ignores caller cancellation but never extends the outer deadline.
// If time is exhausted or cleanup fails, reconciliation is explicitly required;
// there is no retry, global cleanup, or next session.
func cleanupContext(parent context.Context) (context.Context, context.CancelFunc) {
	d, ok := parent.Deadline()
	if !ok {
		return context.WithTimeout(context.WithoutCancel(parent), slotSeconds*time.Second)
	}
	return context.WithDeadline(context.WithoutCancel(parent), d)
}

func simulatePlan(ctx context.Context, p executionPlan, e planningExecutor, deadline deadlineFactory) simulationReport {
	r := simulationReport{ExecutionStatus: "not_run"}
	enter := func(s executionState) {
		r.State = s
		r.Trace = append(r.Trace, s)
	}
	enter(statePlanned)
	if validateExecutionPlan(p) != nil || ctx == nil || e == nil || deadline == nil {
		enter(stateInvalid)
		return r
	}
	// The adapter receives independent canonical argv slices, not aliases into
	// the caller's plan. All actual workload paths remain absent.
	p, _ = newExecutionPlan(p.Scenario, p.Profile)
	total, stopTotal := deadline(ctx, totalSeconds*time.Second)
	defer stopTotal()
	run := func(parent context.Context, s executionState, action func(context.Context) error) executionState {
		if f := failureState(parent, nil); f != "" {
			return f
		}
		enter(s)
		step, stop := deadline(parent, slotSeconds*time.Second)
		defer stop()
		if f := failureState(step, nil); f != "" {
			return f
		}
		err := action(step)
		return failureState(step, err)
	}
	clean := func(parent context.Context, s executionState, action func(context.Context) error) bool {
		enter(s)
		detached, stop := cleanupContext(parent)
		defer stop()
		step, cancel := deadline(detached, slotSeconds*time.Second)
		defer cancel()
		// Always invoke the owned-resource cleanup seam, even if its context
		// is already expired. It must not report confirmed cleanup then.
		err := action(step)
		if failureState(step, err) != "" || step.Err() != nil {
			r.CleanupPending = true
			return false
		}
		return true
	}
	f := run(total, statePreflight, e.preflight)
	if f != "" {
		r.Failure = f
		enter(f)
		return r
	}
	buildAttempted := false
	f = run(total, stateBuild, func(c context.Context) error {
		buildAttempted = true
		return e.build(c)
	})
	if f == "" {
		for session := 1; session <= 2; session++ {
			sessionCtx, stopSession := deadline(total, sessionSeconds*time.Second)
			guarded := false
			f = run(sessionCtx, stateGuard, func(c context.Context) error {
				err := e.guardSession(c, session)
				// Only a successful read-only guard authorizes the owned
				// session cleanup seam; never touch a rejected target.
				guarded = err == nil
				return err
			})
			if f == "" {
				for _, slot := range p.Slots {
					if slot.Session != session {
						continue
					}
					state := stateMeasure
					if slot.Phase == "warmup" {
						state = stateWarmup
					}
					f = run(sessionCtx, state, func(c context.Context) error {
						return e.slot(c, slot)
					})
					if f != "" {
						break
					}
					if state == stateWarmup {
						r.Warmups++
					} else {
						r.MeasuredSlots++
					}
				}
			}
			if guarded {
				clean(sessionCtx, stateCleanupSession, func(c context.Context) error {
					return e.cleanupSession(c, session)
				})
			}
			if f == "" {
				f = failureState(sessionCtx, nil)
			}
			stopSession()
			if f != "" || r.CleanupPending {
				break
			}
		}
	}
	if buildAttempted {
		clean(total, stateCleanupBuild, e.cleanupBuild)
	}
	if f == "" {
		f = failureState(total, nil)
	}
	r.Failure = f
	switch {
	case r.CleanupPending:
		enter(stateCleanupUnconfirmed)
	case f != "":
		enter(f)
	default:
		enter(stateSimulated)
	}
	return r
}
