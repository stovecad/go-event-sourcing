package main

import (
	"fmt"
	"testing"

	es "github.com/stovecad/go-event-sourcing"
)

const future = "2099-01-01T00:00:00Z"
const past = "2000-01-01T00:00:00Z"
const fixedNow = "2026-12-09T07:00:00Z"

func testScope(context, id string) scope {
	return scope{Context: context, Key: es.AggregateKey{OrganizationID: "tenant-saga", AggregateType: "process.fulfillment-saga", AggregateID: id}}
}
func resource(i int) string {
	if i == 0 {
		return "stock-1"
	}
	return "carrier-1"
}
func providerResult(s scope, i, attempt int, direction, result string) input {
	ref := ""
	if direction == release || result == success {
		ref = resource(i)
	}
	return input{Kind: direction, Step: i, Attempt: attempt, Action: s.action(i, direction), Outcome: result, Resource: ref, Evidence: fmt.Sprintf("%s-%d-%s", direction, i, result)}
}
func result(i, attempt int, direction, status string) func(state) input {
	return func(s state) input { return providerResult(s.Scope, i, attempt, direction, status) }
}
func op(kind string) func(state) input { return func(state) input { return input{Kind: kind} } }
func fireDeadline(s state) input       { return s.Deadline.firingInput() }
func fireWatch(i int) func(state) input {
	return func(s state) input { return s.Steps[i].Watch.firingInput() }
}
func deadDeadline(s state) input { return input{Kind: dead, Ref: s.Deadline.Ref} }
func deadWatch(i int) func(state) input {
	return func(s state) input { return input{Kind: dead, Ref: s.Steps[i].Watch.Ref} }
}
func proof(i int, direction, status string) func(state) input {
	return func(s state) input {
		in := providerResult(s.Scope, i, 1, direction, status)
		in.Kind = resolve
		in.Direction = direction
		if direction == release {
			in.Attempt = 0
		}
		return in
	}
}
func modified(f func(state) input, modify func(*input)) func(state) input {
	return func(s state) input { in := f(s); modify(&in); return in }
}

type expectation struct {
	makeInput        func(state) input
	phase, direction string
	step, attempt    int
	noop, reject     bool
	// Additional obligation assertions, independent of the implementation's phase.
	check func(state) bool
}

func expect(f func(state) input, phase string) expectation {
	return expectation{makeInput: f, phase: phase}
}
func emit(f func(state) input, phase, direction string, i, attempt int) expectation {
	return expectation{makeInput: f, phase: phase, direction: direction, step: i, attempt: attempt}
}
func noOp(f func(state) input, phase string) expectation {
	e := expect(f, phase)
	e.noop = true
	return e
}
func reject(f func(state) input) expectation                 { return expectation{makeInput: f, reject: true} }
func must(e expectation, check func(state) bool) expectation { e.check = check; return e }
func bothObligated(s state) bool {
	return s.Steps[0].Compensation == required && s.Steps[1].Compensation != released && s.Steps[1].Compensation != ""
}
func unknownB(s state) bool {
	return s.Steps[1].Forward == awaiting && s.Steps[0].Compensation == required && s.Steps[0].Attempts == 0
}
func intervened(i, attempt int, reason string) func(state) bool {
	return func(s state) bool {
		p := s.Steps[i]
		return p.Forward == succeeded && p.Compensation == intervention && p.Attempts == attempt && p.InterventionReason == reason && p.Watch.Disposition != active
	}
}

type vector struct {
	id, due string
	steps   []expectation
}

func vectors() []vector {
	a := result(0, 1, forward, success)
	b := result(1, 1, forward, success)
	bn := result(1, 1, forward, noEffect)
	ra := result(0, 1, release, success)
	rb := result(1, 1, release, success)
	aOK := emit(a, "running", forward, 1, 1)
	bOK := expect(b, "running")
	cancelBoth := must(emit(op(cancel), "compensating", release, 1, 1), bothObligated)
	return []vector{
		{"V01-happy", future, []expectation{aOK, bOK, expect(op(finalize), completed), noOp(a, completed), reject(op(cancel)), reject(op(start))}},
		{"V02-partial", future, []expectation{aOK, emit(bn, "compensating", release, 0, 1), expect(ra, "compensated")}},
		{"V03-reverse", future, []expectation{aOK, bOK, cancelBoth, reject(proof(0, release, success)), emit(rb, "compensating", release, 0, 1), expect(ra, "compensated"), noOp(rb, "compensated")}},
		{"V04-late-A", future, []expectation{expect(op(cancel), "intervention_required"), noOp(result(0, 1, forward, ambiguous), "intervention_required"), emit(a, "compensating", release, 0, 1), expect(ra, "compensated")}},
		{"V05-late-B-deadline", past, []expectation{aOK, must(expect(fireDeadline, "intervention_required"), unknownB), reject(proof(0, release, success)), emit(b, "compensating", release, 1, 1), emit(rb, "compensating", release, 0, 1), expect(ra, "compensated")}},
		{"V06-B-no-effect", future, []expectation{aOK, must(expect(op(cancel), "intervention_required"), unknownB), reject(proof(0, release, success)), emit(bn, "compensating", release, 0, 1), expect(ra, "compensated")}},
		{"V07-retry-late-success", future, []expectation{aOK, bOK, cancelBoth, expect(result(1, 1, release, retryable), "compensating"), noOp(result(1, 1, release, ambiguous), "compensating"), emit(fireWatch(1), "compensating", release, 1, 2), emit(rb, "compensating", release, 0, 1), noOp(result(1, 2, release, permanent), "compensating"), expect(ra, "compensated")}},
		{"V08-exhausted", future, []expectation{aOK, emit(bn, "compensating", release, 0, 1), emit(fireWatch(0), "compensating", release, 0, 2), emit(fireWatch(0), "compensating", release, 0, 3), must(expect(fireWatch(0), "intervention_required"), intervened(0, 3, "exhausted")), must(noOp(result(0, 3, release, retryable), "intervention_required"), intervened(0, 3, "exhausted")), reject(result(0, 4, release, success)), expect(proof(0, release, success), "compensated")}},
		{"V09-permanent", future, []expectation{aOK, bOK, cancelBoth, must(expect(result(1, 1, release, permanent), "intervention_required"), intervened(1, 1, "permanent")), must(noOp(result(1, 1, release, retryable), "intervention_required"), intervened(1, 1, "permanent")), reject(proof(0, release, success)), emit(rb, "compensating", release, 0, 1), expect(ra, "compensated")}},
		{"V10-dead-deadline", past, []expectation{expect(deadDeadline, "intervention_required"), expect(proof(0, forward, noEffect), "compensated")}},
		{"V11-dead-watchdog", future, []expectation{aOK, emit(bn, "compensating", release, 0, 1), must(expect(deadWatch(0), "intervention_required"), intervened(0, 1, "dead_watchdog")), must(noOp(result(0, 1, release, ambiguous), "intervention_required"), intervened(0, 1, "dead_watchdog")), expect(proof(0, release, success), "compensated")}},
		{"V12-invalid", future, []expectation{reject(b), reject(modified(a, func(in *input) { in.Action = "wrong" })), reject(result(0, 2, forward, success)), aOK, reject(modified(a, func(in *input) { in.Resource = "changed" })), reject(result(0, 1, forward, noEffect)), reject(result(1, 1, release, success)), bOK, expect(op(finalize), completed)}},
	}
}
func checkExpectation(t *testing.T, e expectation, before, after state, out intent) {
	t.Helper()
	if after.phase() != e.phase {
		t.Fatalf("phase %s want %s", after.phase(), e.phase)
	}
	if e.noop != (before == after) {
		t.Fatalf("unexpected state mutation: noop=%v", e.noop)
	}
	if e.direction == "" {
		if out != (intent{}) {
			t.Fatalf("unexpected intent: %+v", out)
		}
	} else {
		ref := ""
		if e.direction == release {
			ref = resource(e.step)
		}
		if out != before.Scope.request(e.step, e.attempt, e.direction, ref) {
			t.Fatalf("wrong intent: %+v", out)
		}
	}
	if e.check != nil && !e.check(after) {
		t.Fatal("obligation/intervention state not preserved")
	}
	if after.phase() == "compensated" || after.phase() == completed {
		for _, tm := range after.timers() {
			if tm.Disposition == active {
				t.Fatal("terminal state has active timer")
			}
		}
		if after.phase() == "compensated" {
			for _, p := range after.Steps {
				if p.Forward == awaiting || p.Forward == succeeded && p.Compensation != released {
					t.Fatal("terminal state lost obligation")
				}
			}
		}
	}
}
func TestSagaDomainVectors(t *testing.T) {
	for _, v := range vectors() {
		t.Run(v.id, func(t *testing.T) {
			before := state{Scope: testScope("pure", v.id)}
			started, err := transition(before, input{Kind: start, Due: v.due}, fixedNow)
			if err != nil || started.Intent != before.Scope.request(0, 1, forward, "") {
				t.Fatal("start", err)
			}
			rootStore, err := newStore()
			if err != nil {
				t.Fatal(err)
			}
			root, err := newRoot(before.Scope, rootStore)
			if err != nil {
				t.Fatal(err)
			}
			event, err := codec.Encode(started)
			if err != nil || root.Record(event) != nil {
				t.Fatal("typed start", err)
			}
			s := started.After
			for i, e := range v.steps {
				in := e.makeInput(s)
				ch, err := transition(s, in, fixedNow)
				if e.reject {
					if err == nil {
						t.Fatalf("step %d accepted invalid input %+v", i, in)
					}
					continue
				}
				if err != nil {
					t.Fatalf("step %d: %v", i, err)
				}
				checkExpectation(t, e, s, ch.After, ch.Intent)
				if !e.noop {
					event, err := codec.Encode(ch)
					if err != nil || root.Record(event) != nil {
						t.Fatalf("step %d typed transition: %v", i, err)
					}
					corrupt := ch
					corrupt.After.Decision = "corrupt"
					if _, err := codec.Encode(corrupt); err == nil {
						t.Fatal("corrupt transition accepted")
					}
				}
				s = ch.After
			}
			if root.Version() != 0 {
				t.Fatal("pure staging claimed durable commit")
			}
		})
	}
}
func TestSagaScopedIdentities(t *testing.T) {
	a := testScope("one", "ab")
	b := testScope("two", "ab")
	c := testScope("one", "a")
	if a.action(0, release) == a.action(0, forward) || a.action(0, release) == a.action(1, release) || a.action(0, release) == b.action(0, release) || a.action(0, release) == c.action(0, release) {
		t.Fatal("logical identity alias")
	}
	if a.timer(watchdog, 0, 1, future).Ref == a.timer(watchdog, 0, 2, future).Ref || a.timer(watchdog, 0, 1, future).Ref == a.timer(deadline, 0, 1, future).Ref {
		t.Fatal("timer identity alias")
	}
	if hash("a", "bc") == hash("ab", "c") {
		t.Fatal("ambiguous identity")
	}
}
