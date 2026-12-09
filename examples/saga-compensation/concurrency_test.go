package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	es "github.com/stovecad/go-event-sourcing"
)

var injected = errors.New("fixture failure after healthy SQL")
var lostACK = errors.New("synthetic lost acknowledgement after physical COMMIT")

func commitWithoutACK(ctx context.Context, tx pgx.Tx, p staged) error {
	if p.claim != nil {
		if err := p.claim.CompleteWithinTx(ctx, tx); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	return lostACK
}
func TestSagaPG16AtomicFaultsAndCommandRecovery(t *testing.T) {
	f := newFixture(t, "atomic")
	initial := commandFor("start", 0, input{Kind: start, Due: future})
	empty := f.inventory(t, f.p)
	for _, point := range []string{"append", "timers", "receipt"} {
		tx := f.begin(t)
		_, err := stageWithFault(f.ctx, tx, f.store, f.s, initial, f.auth, nil, false, func(got string) error {
			if got == point {
				return injected
			}
			return nil
		})
		if !errors.Is(err, injected) {
			t.Fatal("fault not reached", point, err)
		}
		var n int
		if err := tx.QueryRow(f.ctx, "SELECT 1").Scan(&n); err != nil || n != 1 {
			t.Fatal("SQL unhealthy", err)
		}
		if err := tx.Rollback(f.ctx); err != nil {
			t.Fatal(err)
		}
		equalInventory(t, empty, f.inventory(t, f.p))
	}
	tx := f.begin(t)
	p := f.prepare(t, tx, initial, nil, false)
	if p.root.Version() != 0 {
		t.Fatal("premature acceptance")
	}
	equalInventory(t, empty, f.inventory(t, f.p))
	original := delivery{outcome: p.result, Raw: append([]byte(nil), p.raw...)}
	if err := commitWithoutACK(f.ctx, tx, p); !errors.Is(err, lostACK) {
		t.Fatal(err)
	}
	p = staged{}
	f.duplicate(t, initial, original)
	a := commandFor("provider-A", 1, providerResult(f.s, 0, 1, forward, success))
	before := f.inventory(t, f.p)
	for _, point := range []string{"append", "timers", "receipt"} {
		tx := f.begin(t)
		_, err := stageWithFault(f.ctx, tx, f.store, f.s, a, f.auth, nil, false, func(got string) error {
			if got == point {
				return injected
			}
			return nil
		})
		if !errors.Is(err, injected) {
			t.Fatal("inbox fault", point, err)
		}
		var n int
		if err := tx.QueryRow(f.ctx, "SELECT 1").Scan(&n); err != nil || n != 1 {
			t.Fatal("SQL unhealthy", err)
		}
		if err := tx.Rollback(f.ctx); err != nil {
			t.Fatal(err)
		}
		equalInventory(t, before, f.inventory(t, f.p))
	}
	two := f.run(t, a, nil)
	rejectB := commandFor("provider-B", 2, providerResult(f.s, 1, 1, forward, noEffect))
	before = f.inventory(t, f.p)
	for _, point := range []string{"append", "timers", "receipt"} {
		tx := f.begin(t)
		_, err := stageWithFault(f.ctx, tx, f.store, f.s, rejectB, f.auth, nil, false, func(got string) error {
			if got == point {
				return injected
			}
			return nil
		})
		if !errors.Is(err, injected) {
			t.Fatal("compensation fault", point, err)
		}
		var n int
		if err := tx.QueryRow(f.ctx, "SELECT 1").Scan(&n); err != nil || n != 1 {
			t.Fatal("SQL unhealthy", err)
		}
		if err := tx.Rollback(f.ctx); err != nil {
			t.Fatal(err)
		}
		equalInventory(t, before, f.inventory(t, f.p))
	}
	b := f.run(t, rejectB, nil)
	// Also roll back completion of a release after cancelling its watchdog.
	ra := commandFor("release-A", b.Version, providerResult(f.s, 0, 1, release, success))
	before = f.inventory(t, f.p)
	tx = f.begin(t)
	_, err := stageWithFault(f.ctx, tx, f.store, f.s, ra, f.auth, nil, false, func(got string) error {
		if got == "receipt" {
			return injected
		}
		return nil
	})
	if !errors.Is(err, injected) {
		t.Fatal(err)
	}
	if err := tx.Rollback(f.ctx); err != nil {
		t.Fatal(err)
	}
	equalInventory(t, before, f.inventory(t, f.p))
	if d := f.run(t, ra, nil); d.Phase != "compensated" {
		t.Fatal(d.Phase)
	}
	f.duplicate(t, initial, original)
	f.duplicate(t, a, two)
	t.Log("SAGA_ATOMIC_FAULTS_COMMAND_RECOVERY PASS")
}

// A sleep alone is not race evidence. Observe the actual PostgreSQL blocker.
func (f fixture) blocked(pid, waiting int32) bool {
	ctx, stop := context.WithTimeout(f.ctx, 2*time.Second)
	defer stop()
	for ctx.Err() == nil {
		var yes bool
		if err := f.p.QueryRow(ctx, "SELECT $1::int = ANY(pg_blocking_pids($2::int))", pid, waiting).Scan(&yes); err != nil {
			return false
		}
		if yes {
			return true
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Millisecond):
		}
	}
	return false
}

type stageResult struct {
	p   staged
	err error
}

func (f fixture) competingStage(tx pgx.Tx, c command, cl *es.TimerClaim, recovering bool) chan stageResult {
	done := make(chan stageResult, 1)
	go func() {
		p, err := stage(f.ctx, tx, f.store, f.s, c, f.auth, cl, recovering)
		done <- stageResult{p, err}
	}()
	return done
}
func TestSagaPG16InboxArbitration(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprint(committed), func(t *testing.T) {
			f := newFixture(t, "inbox-arbitration")
			one := f.start(t, future)
			c := commandFor("same-message", one.Version, providerResult(f.s, 0, 1, forward, success))
			baseline := f.inventory(t, f.p)
			a, b := f.begin(t), f.begin(t)
			first := f.prepare(t, a, c, nil, false)
			if err := f.auth(f.ctx, b, f.s, c); err != nil {
				t.Fatal(err)
			}
			receipt, err := f.store.ReadInboxWithinTx(f.ctx, b, c.key(f.s), c.fingerprint(f.s))
			if err != nil || receipt != nil {
				t.Fatal("uncommitted inbox receipt visible", err)
			}
			pid, waiting := int32(a.Conn().PgConn().PID()), int32(b.Conn().PgConn().PID())
			done := f.competingStage(b, c, nil, true)
			seen := f.blocked(pid, waiting)
			var resolution error
			if committed {
				resolution = commitWithoutACK(f.ctx, a, first)
			} else {
				resolution = a.Rollback(f.ctx)
			}
			if committed && !errors.Is(resolution, lostACK) || !committed && resolution != nil {
				rollback(f.ctx, a)
			}
			second := <-done
			if !seen || second.err != nil || committed && !errors.Is(resolution, lostACK) || !committed && resolution != nil {
				t.Fatal("actual duplicate arbitration", seen, resolution, second.err)
			}
			if committed {
				if second.p.root != nil || second.p.result != first.result || !bytes.Equal(second.p.raw, first.raw) {
					t.Fatal("winner receipt changed")
				}
			} else {
				equalInventory(t, baseline, f.inventory(t, f.p))
				if second.p.root == nil || !second.p.result.Changed {
					t.Fatal("rollback did not transfer claim ownership")
				}
			}
			original := delivery{outcome: second.p.result, Raw: append([]byte(nil), second.p.raw...)}
			f.finish(t, b, second.p)
			first = staged{}
			after := f.inventory(t, f.p)
			delta(t, baseline, after, c, original)
			f.duplicate(t, c, original)
			bad := c
			bad.Input.Evidence = "different-provider-proof"
			if _, err := execute(f.ctx, f.p, f.store, f.s, bad, f.auth, nil, true); !errors.Is(err, es.ErrInboxConflict) {
				t.Fatal("fingerprint mismatch", err)
			}
			equalInventory(t, after, f.inventory(t, f.p))
			semantic := c
			semantic.ID = "different-message-same-fact"
			d := f.run(t, semantic, nil)
			if d.Changed || d.Intent != (intent{}) || d.Version != original.Version {
				t.Fatal("semantic duplicate redispatched")
			}
			delta(t, after, f.inventory(t, f.p), semantic, d)
			next := f.run(t, commandFor("provider-B", d.Version, providerResult(f.s, 1, 1, forward, noEffect)), nil)
			if next.Intent != f.s.request(0, 1, release, resource(0)) {
				t.Fatal("partial compensation")
			}
			f.duplicate(t, c, original)
			f.duplicate(t, semantic, d)
			t.Log("SAGA_INBOX_ARBITRATION PASS", committed)
		})
	}
}
func (f fixture) compete(t *testing.T, winner, loser command, winnerClaim, loserClaim *es.TimerClaim) (delivery, delivery, error) {
	t.Helper()
	before := f.inventory(t, f.p)
	a, b := f.begin(t), f.begin(t)
	first := f.prepare(t, a, winner, winnerClaim, false)
	pid, waiting := int32(a.Conn().PgConn().PID()), int32(b.Conn().PgConn().PID())
	done := f.competingStage(b, loser, loserClaim, false)
	seen := f.blocked(pid, waiting)
	win, err := finish(f.ctx, a, first)
	if err != nil {
		rollback(f.ctx, a)
	}
	second := <-done
	if err != nil || !seen {
		t.Fatal("saga fence not observed", seen, err)
	}
	d := delivery{outcome: win, Raw: first.raw}
	mid := f.inventory(t, f.p)
	delta(t, before, mid, winner, d)
	if second.err != nil {
		if err := b.Rollback(f.ctx); err != nil {
			t.Fatal(err)
		}
		equalInventory(t, mid, f.inventory(t, f.p))
		return d, delivery{}, second.err
	}
	two := f.finish(t, b, second.p)
	dd := delivery{outcome: two, Raw: second.p.raw}
	delta(t, mid, f.inventory(t, f.p), loser, dd)
	return d, dd, nil
}
func TestSagaPG16AbortForwardWinnerOrders(t *testing.T) {
	for _, kind := range []string{cancel, deadline} {
		for _, abortFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s-%t", kind, abortFirst), func(t *testing.T) {
				f := newFixture(t, "abort-forward")
				due := future
				if kind == deadline {
					due = past
				}
				one := f.start(t, due)
				incoming := commandFor("stock-result", one.Version, providerResult(f.s, 0, 1, forward, success))
				abort := commandFor("abort", one.Version, input{Kind: cancel})
				var claim *es.TimerClaim
				if kind == deadline {
					abort = commandFor("ignored", one.Version, one.State.Deadline.firingInput())
					claim = f.claim(t, abort.Input.Ref, time.Minute)
				}
				if abortFirst {
					x, y, err := f.compete(t, abort, incoming, claim, nil)
					if err != nil || x.Phase != "intervention_required" || y.Intent != f.s.request(0, 1, release, resource(0)) || y.State.Steps[1].Forward != "" {
						t.Fatal("abort first lost late A obligation", err)
					}
				} else {
					x, y, err := f.compete(t, incoming, abort, nil, claim)
					if x.Intent != f.s.request(1, 1, forward, "") {
						t.Fatal("forward winner did not dispatch B")
					}
					if kind == cancel {
						if !errors.Is(err, es.ErrVersionConflict) {
							t.Fatal("stale cancel expected version", err)
						}
						y = f.run(t, commandFor("fresh-authorized-cancel", x.Version, input{Kind: cancel}), nil)
					} else if err != nil {
						t.Fatal("timer did not derive version under fence", err)
					}
					if y.Phase != "intervention_required" || !unknownB(y.State) || y.Intent != (intent{}) {
						t.Fatal("B possible-effect obligation lost")
					}
					late := f.run(t, commandFor("late-B", y.Version, providerResult(f.s, 1, 1, forward, success)), nil)
					if late.Intent != f.s.request(1, 1, release, resource(1)) || !bothObligated(late.State) {
						t.Fatal("late B order")
					}
				}
				t.Log("SAGA_ABORT_FORWARD_SERIALIZATION PASS", kind, abortFirst)
			})
		}
	}
}
func TestSagaPG16FinalizeDeadlineWinnerOrders(t *testing.T) {
	for _, finalFirst := range []bool{false, true} {
		t.Run(fmt.Sprint(finalFirst), func(t *testing.T) {
			f := newFixture(t, "finalize-deadline")
			one := f.start(t, past)
			two := f.run(t, commandFor("stock", one.Version, providerResult(f.s, 0, 1, forward, success)), nil)
			three := f.run(t, commandFor("carrier", two.Version, providerResult(f.s, 1, 1, forward, success)), nil)
			cl := f.claim(t, one.State.Deadline.Ref, time.Minute)
			fire := commandFor("ignored", three.Version, one.State.Deadline.firingInput())
			fin := commandFor("finalize", three.Version, input{Kind: finalize})
			if finalFirst {
				a, _, err := f.compete(t, fin, fire, nil, cl)
				if err == nil || a.Phase != completed || a.State.Deadline.Disposition != cancelled || a.Intent != (intent{}) {
					t.Fatal("finalize winner", err)
				}
			} else {
				a, _, err := f.compete(t, fire, fin, cl, nil)
				if !errors.Is(err, es.ErrVersionConflict) || a.Intent != f.s.request(1, 1, release, resource(1)) || a.State.Deadline.Disposition != completed || !bothObligated(a.State) {
					t.Fatal("deadline winner", err)
				}
			}
			t.Log("SAGA_FINALIZE_DEADLINE_SERIALIZATION PASS", finalFirst)
		})
	}
}
func TestSagaPG16TimerOriginalRecovery(t *testing.T) {
	f := newFixture(t, "timer-recovery")
	one := f.start(t, past)
	two := f.run(t, commandFor("stock", one.Version, providerResult(f.s, 0, 1, forward, success)), nil)
	cl := f.claim(t, one.State.Deadline.Ref, time.Minute)
	c := commandFor("ignored", one.Version, one.State.Deadline.firingInput())
	tx := f.begin(t)
	p := f.prepare(t, tx, c, cl, false)
	if p.result.Expected != two.Version || p.result.Version != two.Version+1 {
		t.Fatal("timer expected version frozen at scheduling")
	}
	original := delivery{outcome: p.result, Raw: p.raw}
	if err := commitWithoutACK(f.ctx, tx, p); !errors.Is(err, lostACK) {
		t.Fatal(err)
	}
	p = staged{}
	next := f.run(t, commandFor("carrier-reject", original.Version, providerResult(f.s, 1, 1, forward, noEffect)), nil)
	f.run(t, commandFor("release", next.Version, providerResult(f.s, 0, 1, release, success)), nil)
	f.duplicate(t, c, original)
	exact := c
	exact.Expected = original.Expected
	f.duplicate(t, exact, original)
	before := f.inventory(t, f.p)
	bad := c
	bad.Expected = original.Version
	if _, err := execute(f.ctx, f.p, f.store, f.s, bad, f.auth, nil, true); err == nil {
		t.Fatal("changed expected version accepted")
	}
	equalInventory(t, before, f.inventory(t, f.p))
	// Deliberately remove only the receipt in this disposable fixture, not
	// a production recovery operation. Existing event/timer evidence must
	// fail closed rather than recreate the timer command.
	if _, err := f.p.Exec(f.ctx, "DELETE FROM es_receipts WHERE command_id=$1", c.ID); err != nil {
		t.Fatal(err)
	}
	before = f.inventory(t, f.p)
	if _, err := execute(f.ctx, f.p, f.store, f.s, c, f.auth, nil, true); !errors.Is(err, inconsistent) {
		t.Fatal("missing receipt with retained firing", err)
	}
	equalInventory(t, before, f.inventory(t, f.p))
	t.Log("SAGA_TIMER_ORIGINAL_RECOVERY PASS")
}
func TestSagaPG16TimerAbsentReceiptOriginalVersion(t *testing.T) {
	f := newFixture(t, "timer-absent-receipt")
	one := f.start(t, past)
	first := f.claim(t, one.State.Deadline.Ref, time.Minute)
	c := commandFor("ignored", one.Version, one.State.Deadline.firingInput())
	before := f.inventory(t, f.p)
	tx := f.begin(t)
	p := f.prepare(t, tx, c, first, false)
	if p.result.Expected != one.Version || p.result.Version != one.Version+1 {
		t.Fatal("original firing did not bind version")
	}
	exact := c
	exact.Expected = p.result.Expected
	if err := tx.Rollback(f.ctx); err != nil {
		t.Fatal(err)
	}
	p = staged{}
	equalInventory(t, before, f.inventory(t, f.p))

	// A legitimate transition advances the stream while the original
	// deadline remains eligible. Obtain a fresh claim of that same generation.
	two := f.run(t, commandFor("stock", one.Version, providerResult(f.s, 0, 1, forward, success)), nil)
	if two.Version != one.Version+1 || two.State.Deadline.Ref != first.Ref() {
		t.Fatal("intervening transition")
	}
	if isDead, err := first.Fail(f.ctx); err != nil || isDead {
		t.Fatal("release original lease", err)
	}
	cl := f.claim(t, first.Ref(), time.Minute)
	if cl.CommandID() != c.ID || cl.Attempt() != first.Attempt()+1 {
		t.Fatal("same-generation retry identity")
	}
	before = f.inventory(t, f.p)
	if _, err := execute(f.ctx, f.p, f.store, f.s, c, f.auth, cl, true); !errors.Is(err, es.ErrInvalidEvent) {
		t.Fatal("receipt-absent recovery refreshed original expected version", err)
	}
	equalInventory(t, before, f.inventory(t, f.p))
	if _, err := execute(f.ctx, f.p, f.store, f.s, exact, f.auth, cl, true); !errors.Is(err, es.ErrVersionConflict) {
		t.Fatal("stale original expected version accepted", err)
	}
	equalInventory(t, before, f.inventory(t, f.p))

	// After a known rollback, a separately chosen fresh invocation may bind
	// the current version; this is not recovery of the discarded attempt.
	fresh := f.run(t, c, cl)
	if fresh.Expected != two.Version || fresh.Version != two.Version+1 || fresh.State.Deadline.Disposition != completed {
		t.Fatal("fresh firing failed to bind current version")
	}
	delta(t, before, f.inventory(t, f.p), c, fresh)
	next := f.run(t, commandFor("carrier-reject", fresh.Version, providerResult(f.s, 1, 1, forward, noEffect)), nil)
	if next.Version <= fresh.Version {
		t.Fatal("historical receipt test did not advance")
	}
	f.duplicate(t, c, fresh)
	exact.Expected = fresh.Expected
	f.duplicate(t, exact, fresh)
	t.Log("SAGA_TIMER_ABSENT_RECEIPT_ORIGINAL_VERSION PASS")
}
func TestSagaPG16HistoricalNoopEvidence(t *testing.T) {
	f := newFixture(t, "historical-noop")
	one := f.start(t, future)
	two := f.run(t, commandFor("actual-result", one.Version, providerResult(f.s, 0, 1, forward, success)), nil)
	// Inject a receipt with a false historical no-op predicate through the
	// real Inbox API. No direct Inbox DML; this is a corruption probe only.
	c := commandFor("forged-noop", two.Version, providerResult(f.s, 0, 1, forward, success))
	fake := outcome{Schema: 1, State: one.State, Phase: one.Phase, Version: one.Version, Expected: one.Version, EventID: one.EventID, CommandID: c.eventID(f.s), Input: c.Input, Now: one.Now}
	raw, err := json.Marshal(fake)
	if err != nil {
		t.Fatal(err)
	}
	tx := f.begin(t)
	claim, receipt, err := f.store.ClaimInboxWithinTx(f.ctx, tx, c.key(f.s), c.fingerprint(f.s))
	if err != nil || claim == nil || receipt != nil {
		t.Fatal(err)
	}
	if err := claim.CompleteWithinTx(f.ctx, raw); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(f.ctx); err != nil {
		t.Fatal(err)
	}
	before := f.inventory(t, f.p)
	if _, err := execute(f.ctx, f.p, f.store, f.s, c, f.auth, nil, true); !errors.Is(err, inconsistent) {
		t.Fatal("false original no-op predicate accepted", err)
	}
	equalInventory(t, before, f.inventory(t, f.p))
}
func TestSagaPG16FreshAuthorityAndIsolation(t *testing.T) {
	f := newFixture(t, "same-id")
	g := newFixture(t, "same-id")
	initial := commandFor("start", 0, input{Kind: start, Due: future})
	one := f.run(t, initial, nil)
	before := g.inventory(t, g.p)
	if _, err := execute(g.ctx, g.p, g.store, f.s, initial, f.auth, nil, true); err == nil {
		t.Fatal("cross-schema authorization")
	}
	equalInventory(t, before, g.inventory(t, g.p))
	two := g.run(t, initial, nil)
	if one.Intent.ID == two.Intent.ID {
		t.Fatal("cross-schema logical identity alias")
	}
	fBefore := f.inventory(t, f.p)
	gBefore := g.inventory(t, g.p)
	c := commandFor("result", one.Version, providerResult(f.s, 0, 1, forward, success))
	bad := c
	bad.Actor = "carrier"
	if _, err := execute(f.ctx, f.p, f.store, f.s, bad, f.auth, nil, false); err == nil {
		t.Fatal("wrong provider accepted")
	}
	equalInventory(t, fBefore, f.inventory(t, f.p))
	equalInventory(t, gBefore, g.inventory(t, g.p))
	d := f.run(t, c, nil)
	other := commandFor("result", two.Version, providerResult(g.s, 0, 1, forward, success))
	g.run(t, other, nil)
	f.duplicate(t, c, d)
	if _, err := f.p.Exec(f.ctx, "CREATE TABLE saga_test_grant(actor text PRIMARY KEY, allowed boolean NOT NULL); INSERT INTO saga_test_grant VALUES('stock',true)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if _, err := f.p.Exec(ctx, "DROP TABLE saga_test_grant RESTRICT"); err != nil {
			t.Error(err)
		}
	})
	base := f.auth
	f.auth = func(ctx context.Context, tx pgx.Tx, s scope, c command) error {
		if err := base(ctx, tx, s, c); err != nil {
			return err
		}
		var allowed bool
		if err := tx.QueryRow(ctx, "SELECT allowed FROM saga_test_grant WHERE actor=$1 FOR SHARE", c.Actor).Scan(&allowed); err != nil {
			return err
		}
		if !allowed {
			return es.ErrInvalidEvent
		}
		return nil
	}
	f.duplicate(t, c, d)
	before = f.inventory(t, f.p)
	a, b := f.begin(t), f.begin(t)
	if _, err := a.Exec(f.ctx, "UPDATE saga_test_grant SET allowed=false WHERE actor='stock'"); err != nil {
		t.Fatal(err)
	}
	pid, waiting := int32(a.Conn().PgConn().PID()), int32(b.Conn().PgConn().PID())
	done := f.competingStage(b, c, nil, true)
	seen := f.blocked(pid, waiting)
	err := a.Commit(f.ctx)
	if err != nil {
		rollback(f.ctx, a)
	}
	v := <-done
	if err != nil || !seen || !errors.Is(v.err, es.ErrInvalidEvent) {
		t.Fatal("fresh authorization before duplicate", seen, err, v.err)
	}
	if err := b.Rollback(f.ctx); err != nil {
		t.Fatal(err)
	}
	equalInventory(t, before, f.inventory(t, f.p))
	t.Log("SAGA_FRESH_AUTHORITY_SCOPE_SCHEMA PASS")
}
