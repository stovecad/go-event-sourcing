package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

// Observe actual backend lock contention; a sleep is not evidence of a race.
// The timeout is below the disposable fixture's lock_timeout.
func blocked(ctx context.Context, p *pgxpool.Pool, pid, waitingPID int32) bool {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	for ctx.Err() == nil {
		var yes bool
		if err := p.QueryRow(ctx, "SELECT $1::int = ANY(pg_blocking_pids($2::int))", pid, waitingPID).Scan(&yes); err != nil {
			return false
		}
		if yes {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return false
}

func compete(t *testing.T, ctx context.Context, p *pgxpool.Pool, store es.Store, s scope, winner, loser command, want totals) outcome {
	t.Helper()
	a, b := begin(t, ctx, p), begin(t, ctx, p)
	first := prepare(t, ctx, a, store, s, winner, nil)
	// Distinct real transactions contend on the same process fence.
	pid, waitingPID := int32(a.Conn().PgConn().PID()), int32(b.Conn().PgConn().PID())
	done := make(chan error, 1)
	go func() {
		_, err := stage(ctx, b, store, s, loser, allowed(s), nil)
		done <- err
	}()
	seen := blocked(ctx, p, pid, waitingPID)
	o, err := finish(ctx, a, first)
	if err != nil {
		rollback(ctx, a)
	}
	loserErr := <-done
	if err != nil || !seen || !errors.Is(loserErr, es.ErrVersionConflict) {
		t.Fatal("expected actual blocked CAS loser", seen, err, loserErr)
	}
	var one int
	if err := b.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatal("loser SQL health", err)
	}
	if err := b.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	expect(t, ctx, p, want)
	return o
}

func TestPM01BConcurrentTransitions(t *testing.T) {
	p := pgtest.Open(t)
	ctx := testContext(t)
	store, s := storeFor(t), testScope()
	one := compete(t, ctx, p, store, s, cmd("first", start, 0, es.TimerRef{}, future),
		cmd("create-loser", start, 0, es.TimerRef{}, past), totals{1, 1, 1, 1, 1, 1})
	two := compete(t, ctx, p, store, s, cmd("move", reschedule, 1, one.State.Ref, future),
		cmd("confirm-loser", confirm, 1, one.State.Ref, ""), totals{1, 2, 2, 2, 2, 2})
	three := compete(t, ctx, p, store, s, cmd("confirm", confirm, 2, two.State.Ref, ""),
		cmd("observe-loser", observe, 2, es.TimerRef{}, ""), totals{1, 3, 3, 3, 3, 2})
	if three.State.Phase != confirmed {
		t.Fatal("terminal state")
	}
	status(t, ctx, p, one.State.Ref, "superseded")
	status(t, ctx, p, two.State.Ref, "cancelled")
	t.Log("PM01B_CONCURRENT_CREATE_TRANSITION_NOOP PASS")
}

var lostACK = errors.New("synthetic lost commit acknowledgement")

// Physically COMMIT first, then synthesize lost ACK. No local acceptance,
// no actual network fault claim. The caller discards its tentative root.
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

type recovery struct {
	value *outcome
	err   error
}

func TestPM01BOriginalReceiptRecovery(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "definitive-rollback"
		if committed {
			name = "physical-commit-lost-ack"
		}
		t.Run(name, func(t *testing.T) {
			p := pgtest.Open(t)
			ctx := testContext(t)
			store, s := storeFor(t), testScope()
			first := run(t, ctx, p, store, s, cmd("first", start, 0, es.TimerRef{}, past), nil)
			cl := claimDue(t, ctx, p, worker(s, time.Minute))
			c := cmd(cl.CommandID(), expire, 1, cl.Ref(), past)
			a, b := begin(t, ctx, p), begin(t, ctx, p)
			pending := prepare(t, ctx, a, store, s, c, cl)
			want := pending.result
			pid, waitingPID := int32(a.Conn().PgConn().PID()), int32(b.Conn().PgConn().PID())
			ch := make(chan recovery, 1)
			go func() {
				got, err := recoverOutcome(ctx, b, store, s, c, allowed(s))
				ch <- recovery{value: got, err: err}
			}()
			seen := blocked(ctx, p, pid, waitingPID)
			var resolution error
			if committed {
				resolution = commitWithoutACK(ctx, a, pending)
			} else {
				resolution = a.Rollback(ctx)
			}
			// Do not keep/ACK the tentative aggregate after uncertain outcome.
			pending = staged{}
			if committed && !errors.Is(resolution, lostACK) || !committed && resolution != nil {
				rollback(ctx, a)
			}
			got := <-ch
			if !seen || got.err != nil || committed && !errors.Is(resolution, lostACK) || !committed && resolution != nil {
				t.Fatal("observed fence and resolution", seen, resolution, got.err)
			}
			if err := b.Commit(ctx); err != nil {
				t.Fatal("recovery read commit", err)
			}
			if committed {
				if got.value == nil || *got.value != want {
					t.Fatal("original receipt not recovered")
				}
				status(t, ctx, p, first.State.Ref, "completed")
			} else {
				if got.value != nil {
					t.Fatal("phantom receipt")
				}
				expect(t, ctx, p, totals{1, 1, 1, 1, 1, 1})
				status(t, ctx, p, first.State.Ref, "inflight")
				want = run(t, ctx, p, store, s, c, cl)
			}
			expect(t, ctx, p, totals{1, 2, 2, 2, 2, 1})
			if duplicate := run(t, ctx, p, store, s, c, nil); duplicate != want {
				t.Fatal("original outcome substitution")
			}
			bad := c
			bad.Expected++
			if _, err := execute(ctx, p, store, s, bad, allowed(s), nil); !errors.Is(err, inconsistent) {
				t.Fatal("mismatched original expected version", err)
			}
			// Deliberate corruption probes in isolated fixture, never a repair API.
			if _, err := p.Exec(ctx, "UPDATE es_receipts SET digest='corrupt' WHERE command_id=$1", c.ID); err != nil {
				t.Fatal(err)
			}
			if _, err := execute(ctx, p, store, s, c, allowed(s), nil); !errors.Is(err, inconsistent) {
				t.Fatal("corrupt original receipt", err)
			}
			if _, err := p.Exec(ctx, "DELETE FROM es_receipts WHERE command_id=$1", c.ID); err != nil {
				t.Fatal(err)
			}
			read := begin(t, ctx, p)
			if _, err := recoverOutcome(ctx, read, store, s, c, allowed(s)); !errors.Is(err, inconsistent) {
				t.Fatal("completed generation missing receipt", err)
			}
			if err := read.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			expect(t, ctx, p, totals{1, 2, 2, 2, 1, 1})
			status(t, ctx, p, first.State.Ref, "completed")
			t.Log("PM01B_ORIGINAL_RECEIPT_FENCE_RECOVERY PASS")
		})
	}
}

func TestPM01BStaleClaimAfterReschedule(t *testing.T) {
	p := pgtest.Open(t)
	ctx := testContext(t)
	store, s := storeFor(t), testScope()
	one := run(t, ctx, p, store, s, cmd("first", start, 0, es.TimerRef{}, past), nil)
	cl := claimDue(t, ctx, p, worker(s, time.Minute))
	two := run(t, ctx, p, store, s, cmd("move", reschedule, 1, one.State.Ref, future), nil)
	if _, err := execute(ctx, p, store, s, cmd(cl.CommandID(), expire, 1, cl.Ref(), past), allowed(s), cl); !errors.Is(err, es.ErrVersionConflict) {
		t.Fatal("stale claim version", err)
	}
	if _, err := execute(ctx, p, store, s, cmd(cl.CommandID(), expire, 2, cl.Ref(), past), allowed(s), cl); err == nil {
		t.Fatal("superseded generation accepted")
	}
	expect(t, ctx, p, totals{1, 2, 2, 2, 2, 2})
	status(t, ctx, p, one.State.Ref, "superseded")
	status(t, ctx, p, two.State.Ref, "pending")
	t.Log("PM01B_STALE_CLAIM_AFTER_RESCHEDULE PASS")
}
