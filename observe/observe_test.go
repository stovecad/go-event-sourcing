package observe

import (
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestContractMatrix(t *testing.T) {
	matrix := []string{
		"append:staged conflict error",
		"integration_append:staged conflict error",
		"receipt_insert:staged error",
		"stream_read:ok error",
		"replay_page:complete more error",
		"snapshot_save:staged conflict error",
		"snapshot_restore:snapshot_used snapshot_fallback error",
		"projection_page:committed error",
		"projection_sweep:ok error",
		"projection_catch_up:caught_up budget_exhausted error",
		"shadow_replay:caught_up budget_exhausted error",
		"reactor_tick:acknowledged retry_scheduled dead_lettered quarantined no_due lease_lost error",
		"reactor_redrive:staged not_eligible error",
		"reactor_resume:staged not_eligible error",
		"timer_schedule:staged conflict error",
		"timer_cancel:staged conflict error",
		"timer_reschedule:staged conflict error",
		"timer_redrive:staged conflict error",
		"timer_claim:claimed no_due lease_lost error",
		"timer_complete:staged lease_lost error",
		"timer_renew:committed lease_lost error",
		"timer_fail:retry_scheduled dead_lettered lease_lost error",
		"inbox_claim:staged duplicate conflict inconsistent error",
		"inbox_read:found not_visible conflict inconsistent error",
		"inbox_complete:staged error",
		"tx_finish:committed rolled_back unknown",
		"tx_reconcile:found not_visible conflict error",
	}
	outcomes := strings.Fields("staged conflict error ok complete more snapshot_used snapshot_fallback committed caught_up budget_exhausted acknowledged retry_scheduled dead_lettered quarantined no_due lease_lost not_eligible claimed duplicate inconsistent found not_visible rolled_back unknown")
	rec := NewRecorder(func(Observation) {})
	start := rec.Start()
	pairs := 0
	for i := 0; i < 256; i++ {
		op := Operation(i)
		var name, allowed string
		if i > 0 && i <= len(matrix) {
			name, allowed, _ = strings.Cut(matrix[i-1], ":")
		}
		if op.String() != name {
			t.Fatalf("operation %d: %q want %q", i, op.String(), name)
		}
		for j := 0; j < 256; j++ {
			outcome := Outcome(j)
			label := ""
			if j > 0 && j <= len(outcomes) {
				label = outcomes[j-1]
			}
			if outcome.String() != label {
				t.Fatalf("outcome %d: %q want %q", j, outcome.String(), label)
			}
			want := name != "" && label != "" && strings.Contains(" "+allowed+" ", " "+label+" ")
			d := Deltas{}
			if label == "staged" && (name == "append" || name == "integration_append") {
				d.EventsStaged = 1
			}
			if name == "replay_page" && label == "more" {
				d.ReplayEvents, d.ReplayPayloadBytes = 1, 1
			}
			if name == "reactor_tick" && (label == "acknowledged" || label == "retry_scheduled" || label == "dead_lettered") {
				d.ReactorClaims = 1
			}
			got := rec.Capture(start, op, outcome, d)
			if (got != (Observation{})) != want {
				t.Fatalf("pair %d/%d %s/%s: got %+v want %t", i, j, name, label, got, want)
			}
			if want {
				pairs++
			}
		}
	}
	if pairs != 87 {
		t.Fatal(pairs)
	}
}

func assertShape(t *testing.T, op Operation, out Outcome, d Deltas, want bool) {
	t.Helper()
	calls := 0
	var emitted Observation
	r := NewRecorder(func(o Observation) { calls++; emitted = o })
	v := r.Capture(r.Start(), op, out, d)
	r.Emit(v)
	if !want {
		if v != (Observation{}) || calls != 0 {
			t.Fatalf("invalid %s/%s %+v emitted %+v", op, out, d, v)
		}
		return
	}
	a, b, elapsed, got := v.Values()
	if calls != 1 || emitted != v || a != op || b != out || elapsed < 0 || got != d {
		t.Fatalf("valid %s/%s %+v rejected or modified: %+v", op, out, d, v)
	}
}

func TestSourceShapeP2(t *testing.T) {
	for _, n := range []int64{1, 257, math.MaxInt64, 0, -1} {
		assertShape(t, OpAppend, OutcomeStaged, Deltas{EventsStaged: n}, n > 0)
	}
	for _, v := range [][2]int64{{1, 0}, {1, 64}, {3, 192}, {4, 256}, {256, 256}, {256, 0}, {0, 0}, {0, 1}, {1, 65}, {3, 193}, {4, 257}, {257, 0}, {1, 257}, {math.MaxInt64, 0}, {1, math.MaxInt64}, {-1, 0}, {1, -1}} {
		n, m := v[0], v[1]
		want := n >= 1 && n <= 256 && m >= 0 && m <= 256 && m <= 64*n
		assertShape(t, OpIntegrationAppend, OutcomeStaged, Deltas{EventsStaged: n, IntegrationIntentsStaged: m}, want)
	}
	for _, out := range []Outcome{OutcomeSnapshotUsed, OutcomeSnapshotFallback} {
		for _, n := range []int64{0, 15, 16, 17, -1} {
			assertShape(t, OpSnapshotRestore, out, Deltas{SnapshotRejected: n, ReplayEvents: math.MaxInt64}, n >= 0 && n <= 16 && (out != OutcomeSnapshotUsed || n <= 15))
		}
	}
	for _, out := range []Outcome{OutcomeAcknowledged, OutcomeRetryScheduled, OutcomeDeadLettered, OutcomeQuarantined, OutcomeNoDue, OutcomeError, OutcomeLeaseLost} {
		for _, claim := range []int64{0, 1, 2, -1} {
			claimOK := claim >= 0 && claim <= 1
			if out == OutcomeAcknowledged || out == OutcomeRetryScheduled || out == OutcomeDeadLettered {
				claimOK = claim == 1
			}
			if out == OutcomeQuarantined || out == OutcomeNoDue {
				claimOK = claim == 0
			}
			for _, v := range [][2]int64{{0, 0}, {1, 1}, {64, 64}, {2048, 64}, {0, 1}, {63, 64}, {65, 65}, {2049, 0}, {-1, 0}, {1, -1}} {
				n, m := v[0], v[1]
				assertShape(t, OpReactorTick, out, Deltas{ReactorSeedScanned: n, ReactorSeedInserted: m, ReactorClaims: claim}, claimOK && n >= 0 && n <= 2048 && m >= 0 && m <= 64 && m <= n)
			}
		}
	}
	for _, out := range []Outcome{OutcomeComplete, OutcomeMore} {
		for _, v := range [][2]int64{{0, 0}, {1, 1}, {256, 256}, {1, math.MaxInt64}, {0, 1}, {1, 0}, {2, 1}, {257, 257}, {-1, 0}, {1, -1}} {
			n, m := v[0], v[1]
			want := n >= 0 && n <= 256 && m >= n && (n != 0 || m == 0) && (out != OutcomeMore || n > 0)
			assertShape(t, OpReplayPage, out, Deltas{ReplayEvents: n, ReplayPayloadBytes: m}, want)
		}
	}
}

func TestDeltaAllowlistAndBounds(t *testing.T) {
	for _, v := range []struct {
		op  Operation
		out Outcome
		max int64
	}{{OpProjectionPage, OutcomeCommitted, 256}, {OpProjectionSweep, OutcomeOK, 16384}, {OpProjectionSweep, OutcomeError, 16384}, {OpProjectionCatchUp, OutcomeCaughtUp, 1048576}, {OpProjectionCatchUp, OutcomeBudgetExhausted, 1048576}, {OpProjectionCatchUp, OutcomeError, 1048576}, {OpShadowReplay, OutcomeCaughtUp, 16777216}, {OpShadowReplay, OutcomeBudgetExhausted, 16777216}, {OpShadowReplay, OutcomeError, 16777216}} {
		for _, n := range []int64{-1, 0, v.max, v.max + 1} {
			assertShape(t, v.op, v.out, Deltas{ProjectionEvents: n}, n >= 0 && n <= v.max)
		}
	}
	assertShape(t, OpStreamRead, OutcomeOK, Deltas{EventsRead: math.MaxInt64}, true)
	assertShape(t, OpAppend, OutcomeStaged, Deltas{EventsStaged: 1, EventsRead: 1}, false)
	assertShape(t, OpReactorTick, OutcomeError, Deltas{ReactorClaims: 1, EventsStaged: 1}, false)
	// A positive delta on an operation with no numeric progress is invalid;
	// all ten fields independently exercise both signs.
	for _, d := range []Deltas{{EventsStaged: 1}, {IntegrationIntentsStaged: 1}, {EventsRead: 1}, {ReplayEvents: 1}, {ReplayPayloadBytes: 1}, {SnapshotRejected: 1}, {ProjectionEvents: 1}, {ReactorSeedScanned: 1}, {ReactorSeedInserted: 1}, {ReactorClaims: 1}, {EventsStaged: -1}, {IntegrationIntentsStaged: -1}, {EventsRead: -1}, {ReplayEvents: -1}, {ReplayPayloadBytes: -1}, {SnapshotRejected: -1}, {ProjectionEvents: -1}, {ReactorSeedScanned: -1}, {ReactorSeedInserted: -1}, {ReactorClaims: -1}} {
		assertShape(t, OpTxFinish, OutcomeCommitted, d, false)
	}
	for _, v := range []struct {
		op Operation
		d  Deltas
	}{{OpAppend, Deltas{EventsStaged: 1}}, {OpIntegrationAppend, Deltas{IntegrationIntentsStaged: 1}}, {OpStreamRead, Deltas{EventsRead: 1}}, {OpReplayPage, Deltas{ReplayEvents: 1}}, {OpSnapshotRestore, Deltas{SnapshotRejected: 1}}, {OpProjectionPage, Deltas{ProjectionEvents: 1}}} {
		assertShape(t, v.op, OutcomeError, v.d, false)
	}
}

func TestRecorderLifecycle(t *testing.T) {
	calls := 0
	r := NewRecorder(func(Observation) { calls++ })
	for _, disabled := range []Recorder{{}, NewRecorder(nil)} {
		if disabled.Enabled() || disabled.Start() != (Stamp{}) || disabled.Capture(r.Start(), OpTxFinish, OutcomeCommitted, Deltas{}) != (Observation{}) {
			t.Fatal("disabled recorder")
		}
		disabled.Emit(r.Capture(r.Start(), OpTxFinish, OutcomeCommitted, Deltas{}))
	}
	if !r.Enabled() || r.Capture(Stamp{}, OpTxFinish, OutcomeCommitted, Deltas{}) != (Observation{}) || r.Capture(Stamp{start: time.Now().Add(time.Hour)}, OpTxFinish, OutcomeCommitted, Deltas{}) != (Observation{}) {
		t.Fatal("invalid stamps")
	}
	r.Emit(Observation{})
	stamp := r.Start()
	sample := r.Capture(stamp, OpTxFinish, OutcomeUnknown, Deltas{})
	if calls != 0 {
		t.Fatal("capture invoked sink")
	}
	_, _, elapsed, _ := sample.Values()
	// Capture freezes elapsed time, independent of delayed publication.
	time.Sleep(time.Millisecond)
	r.Emit(sample)
	_, _, after, _ := sample.Values()
	if calls != 1 || after != elapsed {
		t.Fatal("deferred publication changed duration")
	}
	panicCalls := 0
	panicky := NewRecorder(func(Observation) { panicCalls++; panic("private failure") })
	panicky.Emit(panicky.Capture(panicky.Start(), OpTxFinish, OutcomeRolledBack, Deltas{}))
	if panicCalls != 1 {
		t.Fatal("sink panic retried")
	}
	// The no-op hot path must not allocate; caller argument construction is separate.
	disabled := NewRecorder(nil)
	if a := testing.AllocsPerRun(1000, func() {
		disabled.Emit(disabled.Capture(disabled.Start(), OpAppend, OutcomeStaged, Deltas{EventsStaged: 1}))
	}); a != 0 {
		t.Fatalf("disabled allocs %g", a)
	}
}

func TestConcurrentRecorder(t *testing.T) {
	var calls atomic.Int64
	r := NewRecorder(func(Observation) { calls.Add(1) })
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(r Recorder) {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				r.Emit(r.Capture(r.Start(), OpStreamRead, OutcomeOK, Deltas{EventsRead: 1}))
			}
		}(r)
	}
	wg.Wait()
	if calls.Load() != 8000 {
		t.Fatal(calls.Load())
	}
}
