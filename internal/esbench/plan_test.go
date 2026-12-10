package esbench

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func mustPlan(t *testing.T) executionPlan {
	t.Helper()
	p, err := newExecutionPlan(replayScenario, pairedProfile)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPairedPlanFixed(t *testing.T) {
	p := mustPlan(t)
	if len(p.Slots) != 42 || len(p.BuildArgv) != 7 || p.ExecutionStatus != "not_run" {
		t.Fatal("plan shape")
	}
	want := []string{"Baseline/Disabled/Enabled", "Enabled/Baseline/Disabled", "Disabled/Enabled/Baseline", "Baseline/Enabled/Disabled", "Disabled/Baseline/Enabled", "Enabled/Disabled/Baseline"}
	for session := 1; session <= 2; session++ {
		start := (session - 1) * 21
		for i, slot := range p.Slots[start : start+21] {
			count := "5000x"
			iterations := 5000
			phase, block := "measured", i/3
			if i < 3 {
				count, iterations, phase, block = "1000x", 1000, "warmup", 0
			}
			if slot.Session != session || slot.Block != block || slot.Slot != i%3+1 || slot.Phase != phase || slot.Iterations != iterations || !reflect.DeepEqual(slot.Argv, []string{"{owned_scratch}/replay.test", "-test.run=^$", "-test.bench=^BenchmarkObservabilityReplay$/^" + slot.Mode + "$", "-test.benchmem", "-test.benchtime=" + count, "-test.count=1", "-test.cpu=2", "-test.timeout=45s"}) {
				t.Fatal("slot mismatch", session, i)
			}
			if i < 3 && slot.Mode != modes[i] {
				t.Fatal("warmup order")
			}
		}
		for b := 0; b < 6; b++ {
			i := start + 3 + b*3
			got := strings.Join([]string{p.Slots[i].Mode, p.Slots[i+1].Mode, p.Slots[i+2].Mode}, "/")
			index := b
			if session == 2 {
				index = 5 - b
			}
			if got != want[index] {
				t.Fatal("permutation", session, b)
			}
		}
	}
	if p.SlotSeconds != 45 || p.SessionSeconds != 900 || p.TotalSeconds != 1800 || p.GOMAXPROCS != 2 || p.Race {
		t.Fatal("profile limits")
	}
	if p.FixtureDatabase != "es105_test" || p.FixtureRole != "es105" || !reflect.DeepEqual(p.FixedEnv, []string{"GOMAXPROCS=2", "GOWORK=off", "GOENV=off", "GOTOOLCHAIN=local", "GOPROXY=off"}) || !reflect.DeepEqual(p.RequiredConsent, []string{"ES105_DISPOSABLE_ONLY=1", "ES105_REQUIRE_PG=1"}) {
		t.Fatal("fixed guard inputs")
	}
	if !bytes.Equal(encode(t, p), encode(t, mustPlan(t))) {
		t.Fatal("nondeterministic plan")
	}
}

func TestPairedPlanValidation(t *testing.T) {
	p := mustPlan(t)
	data := encode(t, p)
	if got, err := decodeExecutionPlan(data); err != nil || !reflect.DeepEqual(got, p) {
		t.Fatal("round trip", err)
	}
	if _, err := DecodeResult(data); err == nil {
		t.Fatal("plan accepted as grouped v1 measurement")
	}
	l, m := synthetic(t)
	old := imported(t, l, m)
	if _, err := decodeExecutionPlan(encode(t, old)); err == nil {
		t.Fatal("grouped evidence accepted as paired plan")
	}
	for _, mutate := range []func(*executionPlan){
		func(p *executionPlan) { p.Version++ },
		func(p *executionPlan) { p.Profile = "unknown" },
		func(p *executionPlan) { p.Scenario = "obs-append-v1" },
		func(p *executionPlan) { p.ExecutionStatus = "complete" },
		func(p *executionPlan) { p.Race = true },
		func(p *executionPlan) { p.TotalSeconds++ },
		func(p *executionPlan) { p.RequiredGuards = nil },
		func(p *executionPlan) { p.RequiredConsent = nil },
		func(p *executionPlan) { p.FixedEnv = append(p.FixedEnv, "PG_URL=forbidden") },
		func(p *executionPlan) { p.FixtureDatabase = "production" },
		func(p *executionPlan) { p.FixtureRole = "postgres" },
		func(p *executionPlan) { p.BuildArgv[0] = "sh" },
		func(p *executionPlan) { p.Slots[3].Argv[1] = "-test.run=." },
		func(p *executionPlan) { p.Slots[3].Iterations++ },
		func(p *executionPlan) { p.Slots[3], p.Slots[4] = p.Slots[4], p.Slots[3] },
		func(p *executionPlan) { p.Slots[4] = p.Slots[3] },
		func(p *executionPlan) { p.Slots = p.Slots[:41] },
	} {
		x := mustPlan(t)
		mutate(&x)
		if _, err := decodeExecutionPlan(encode(t, x)); err == nil {
			t.Fatal("tampered plan accepted")
		}
	}
	for _, bad := range [][]byte{
		append(append([]byte{}, data...), []byte("{}")...),
		bytes.Replace(data, []byte("{"), []byte(`{"unknown":1,`), 1),
		bytes.Replace(data, []byte("{"), []byte(`{"schema_version":1,`), 1),
	} {
		if _, err := decodeExecutionPlan(bad); err == nil {
			t.Fatal("invalid JSON accepted")
		}
	}
}

type fakePlanningExecutor struct {
	calls  []string
	fail   string
	onCall func(context.Context, string) error
}

func (f *fakePlanningExecutor) call(c context.Context, label string) error {
	f.calls = append(f.calls, label)
	if f.onCall != nil {
		if err := f.onCall(c, label); err != nil {
			return err
		}
	}
	if label == f.fail {
		return errors.New("must not appear in receipt")
	}
	return nil
}
func (f *fakePlanningExecutor) preflight(c context.Context) error { return f.call(c, "preflight") }
func (f *fakePlanningExecutor) build(c context.Context) error     { return f.call(c, "build") }
func (f *fakePlanningExecutor) guardSession(c context.Context, s int) error {
	return f.call(c, "guard"+string(rune('0'+s)))
}
func (f *fakePlanningExecutor) slot(c context.Context, s plannedSlot) error {
	return f.call(c, s.Phase+string(rune('0'+s.Session)))
}
func (f *fakePlanningExecutor) cleanupSession(c context.Context, s int) error {
	return f.call(c, "cleanup"+string(rune('0'+s)))
}
func (f *fakePlanningExecutor) cleanupBuild(c context.Context) error {
	return f.call(c, "cleanup-build")
}

func TestPlanningSimulationOrder(t *testing.T) {
	f := &fakePlanningExecutor{}
	r := simulatePlan(context.Background(), mustPlan(t), f, context.WithTimeout)
	if r.State != stateSimulated || r.ExecutionStatus != "not_run" || r.Warmups != 6 || r.MeasuredSlots != 36 || r.CleanupPending {
		t.Fatal(r)
	}
	want := []string{"preflight", "build"}
	for _, s := range []string{"1", "2"} {
		want = append(want, "guard"+s)
		for i := 0; i < 3; i++ {
			want = append(want, "warmup"+s)
		}
		for i := 0; i < 18; i++ {
			want = append(want, "measured"+s)
		}
		want = append(want, "cleanup"+s)
	}
	want = append(want, "cleanup-build")
	if !reflect.DeepEqual(f.calls, want) {
		t.Fatal(f.calls)
	}
}

func TestPlanningSimulationStops(t *testing.T) {
	for _, tc := range []struct {
		fail  string
		state executionState
		calls []string
	}{
		{"preflight", stateFailed, []string{"preflight"}},
		{"build", stateFailed, []string{"preflight", "build", "cleanup-build"}},
		{"guard1", stateFailed, []string{"preflight", "build", "guard1", "cleanup-build"}},
		{"warmup1", stateFailed, []string{"preflight", "build", "guard1", "warmup1", "cleanup1", "cleanup-build"}},
		{"measured1", stateFailed, []string{"preflight", "build", "guard1", "warmup1", "warmup1", "warmup1", "measured1", "cleanup1", "cleanup-build"}},
	} {
		t.Run(tc.fail, func(t *testing.T) {
			f := &fakePlanningExecutor{fail: tc.fail}
			r := simulatePlan(context.Background(), mustPlan(t), f, context.WithTimeout)
			if r.State != tc.state || !reflect.DeepEqual(f.calls, tc.calls) || r.ExecutionStatus != "not_run" {
				t.Fatal(r, f.calls)
			}
		})
	}
	f := &fakePlanningExecutor{fail: "cleanup1"}
	r := simulatePlan(context.Background(), mustPlan(t), f, context.WithTimeout)
	if r.State != stateCleanupUnconfirmed || !r.CleanupPending || has(f.calls, "guard2") || f.calls[len(f.calls)-1] != "cleanup-build" {
		t.Fatal(r, f.calls)
	}
	f = &fakePlanningExecutor{fail: "guard2"}
	r = simulatePlan(context.Background(), mustPlan(t), f, context.WithTimeout)
	if r.State != stateFailed || r.Warmups != 3 || r.MeasuredSlots != 18 || has(f.calls, "warmup2") || has(f.calls, "cleanup2") || !has(f.calls, "cleanup-build") {
		t.Fatal(r, f.calls)
	}
	f = &fakePlanningExecutor{fail: "cleanup-build"}
	r = simulatePlan(context.Background(), mustPlan(t), f, context.WithTimeout)
	if r.State != stateCleanupUnconfirmed || !r.CleanupPending {
		t.Fatal(r)
	}
	p := mustPlan(t)
	p.Slots[0].Argv[0] = "sh"
	f = &fakePlanningExecutor{}
	if r = simulatePlan(context.Background(), p, f, context.WithTimeout); r.State != stateInvalid || len(f.calls) != 0 {
		t.Fatal(r, f.calls)
	}
}

func TestPlanningCancellationAndDeadlines(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f := &fakePlanningExecutor{}
	if r := simulatePlan(ctx, mustPlan(t), f, context.WithTimeout); r.State != stateCanceled || len(f.calls) != 0 {
		t.Fatal(r, f.calls)
	}
	ctx, cancel = context.WithCancel(context.Background())
	f = &fakePlanningExecutor{onCall: func(c context.Context, label string) error {
		if label == "measured1" {
			cancel()
			<-c.Done()
			return nil // returning nil after cancellation must not be success.
		}
		if strings.HasPrefix(label, "cleanup") && c.Err() != nil {
			t.Fatal("cleanup must survive cancellation before deadline")
		}
		return nil
	}}
	r := simulatePlan(ctx, mustPlan(t), f, context.WithTimeout)
	if r.State != stateCanceled || r.MeasuredSlots != 0 || !has(f.calls, "cleanup1") || !has(f.calls, "cleanup-build") || has(f.calls, "guard2") {
		t.Fatal(r, f.calls)
	}
	for _, duration := range []time.Duration{45 * time.Second, 15 * time.Minute, 30 * time.Minute} {
		t.Run(duration.String(), func(t *testing.T) {
			counts := map[time.Duration]int{}
			f := &fakePlanningExecutor{}
			factory := func(c context.Context, d time.Duration) (context.Context, context.CancelFunc) {
				counts[d]++
				// Time out before first measurement for the per-slot budget,
				// or before work for the session/total budgets.
				if d == duration && (d != 45*time.Second || counts[d] == 7) {
					return context.WithDeadline(c, time.Now().Add(-time.Second))
				}
				return context.WithTimeout(c, d)
			}
			r := simulatePlan(context.Background(), mustPlan(t), f, factory)
			if r.Failure != stateTimedOut || has(f.calls, "guard2") || r.MeasuredSlots != 0 || counts[duration] == 0 {
				t.Fatal(r, counts, f.calls)
			}
		})
	}
}

func TestPlanningTimeoutDuringStepAndCleanup(t *testing.T) {
	f := &fakePlanningExecutor{onCall: func(c context.Context, label string) error {
		if label == "measured1" {
			return context.DeadlineExceeded
		}
		if label == "cleanup1" {
			return errors.New("cleanup failure")
		}
		return nil
	}}
	r := simulatePlan(context.Background(), mustPlan(t), f, context.WithTimeout)
	if r.State != stateCleanupUnconfirmed || r.Failure != stateTimedOut || r.MeasuredSlots != 0 || !r.CleanupPending || has(f.calls, "guard2") {
		t.Fatal(r, f.calls)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	f = &fakePlanningExecutor{onCall: func(c context.Context, label string) error {
		d, ok := c.Deadline()
		if !ok || time.Until(d) > 45*time.Second {
			t.Fatal("unbounded step", label)
		}
		return nil
	}}
	if r = simulatePlan(ctx, mustPlan(t), f, context.WithTimeout); r.State != stateSimulated {
		t.Fatal(r)
	}
}

func TestPlanningCLI(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "plan.json")
	args := []string{"plan", "--scenario", replayScenario, "--profile", pairedProfile, "--out", path}
	var out, stderr bytes.Buffer
	if code := Run(args, &out, &stderr); code != 0 {
		t.Fatal(code, stderr.String())
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeExecutionPlan(b); err != nil {
		t.Fatal(err)
	}
	if code := Run([]string{"validate-plan", "--input", path}, &out, &stderr); code != 0 || !strings.Contains(out.String(), `"isolation": "not_verified"`) {
		t.Fatal(code, out.String(), stderr.String())
	}
	for _, bad := range [][]string{args, {"run", "--scenario", replayScenario}, {"plan", "--scenario", replayScenario, "--profile", "other", "--out", filepath.Join(dir, "bad")}, {"plan", "--scenario", replayScenario, "--profile", pairedProfile, "--pg-url", "forbidden"}, {"validate-plan", "--input", path, "--input", path}} {
		if code := Run(bad, &out, &stderr); code != 1 {
			t.Fatal("unsafe command accepted", code)
		}
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(b, after) {
		t.Fatal("plan overwritten")
	}
}
