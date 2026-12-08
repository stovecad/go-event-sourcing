//go:build linux

package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type disc02NativeCounters struct {
	PrototypeTicks, PrototypeCandidateAttempts, PrototypeConsumedPrefix, PrototypeCompleted int64
	ReactorTicks, BaselineWraps, BaselineDeferred                                           int64
}

type disc02LateProof struct {
	LowID, HighFirstID, HighLastID, HighCount int64
	StepNS, LowCommittedNS                    int64
	LowerNS, UpperNS                          []int64
}

// Hold a low-ID physical transaction while committing 64 higher IDs on a
// different stream. Perform one native scheduler cycle before low COMMIT.
// An independent readback verifies the ordering, not a sleep or sequence guess.
func disc02Late(c context.Context, f *disc02Fixture, reader *pgxpool.Conn, s Store, cell disc02Cell, versions *[256]int64, start time.Time, step func(context.Context) (int, int, error)) ([]disc02Commit, disc02LateProof, error) {
	var proof disc02LateProof
	first := cell.History + 64
	stream := (first / 64) % len(versions)
	highStream := (stream + 1) % len(versions)
	key := AggregateKey{OrganizationID: disc02Org, AggregateType: "disc02", AggregateID: fmt.Sprintf("stream-%03d", stream)}
	id := fmt.Sprintf("disc02-%d", first)
	one, cancel := context.WithTimeout(c, 5*time.Second)
	defer cancel()
	began := time.Now()
	tx, err := f.pool.Begin(one)
	if err != nil {
		return nil, proof, err
	}
	defer rollbackOwnedTx(one, tx)
	envs, err := s.AppendWithinTx(one, tx, key, ExpectedVersion(versions[stream]), EventMetadata{CommitID: id, CommandID: id, ActorID: "fixture"}, []Event{{Type: "Eligible", SchemaVersion: 1, Payload: disc02Payload(first)}})
	if err != nil || len(envs) != 1 {
		return nil, proof, errors.New("late append refused")
	}
	proof.LowID = envs[0].EventID
	if err := s.InsertReceiptWithinTx(one, tx, Receipt{Key: key, CommandID: id, ActorID: "fixture", CanonicalDigest: id, OriginalExpectedVersion: ExpectedVersion(versions[stream]), Outcome: json.RawMessage(`{"ok":true}`)}); err != nil {
		return nil, proof, err
	}
	high, err := disc02AppendFor(one, f.pool, s, cell, first+1, first+65, versions, start, disc02Org, highStream)
	if err != nil {
		return nil, proof, err
	}
	if err := reader.QueryRow(one, "SELECT min(event_id),max(event_id),count(*) FROM es_stored_events WHERE commit_id=$1", fmt.Sprintf("disc02-%d", first+1)).Scan(&proof.HighFirstID, &proof.HighLastID, &proof.HighCount); err != nil ||
		proof.HighCount != 64 || proof.HighFirstID <= proof.LowID {
		return nil, proof, errors.New("late ID ordering not verified")
	}
	observe := time.Now()
	if _, _, err := step(one); err != nil {
		return nil, proof, err
	}
	proof.StepNS = time.Since(observe).Nanoseconds()
	var visible, pairs int
	if err := reader.QueryRow(one, "SELECT (SELECT count(*) FROM es_stored_events WHERE event_id=$1),(SELECT count(*) FROM es_reactor_deliveries WHERE event_id=$1)", proof.LowID).Scan(&visible, &pairs); err != nil || visible != 0 || pairs != 0 {
		return nil, proof, errors.New("uncommitted late event became visible")
	}
	if err := tx.Commit(one); err != nil {
		return nil, proof, err
	}
	proof.LowCommittedNS = time.Since(start).Nanoseconds()
	versions[stream]++
	low := disc02Commit{First: first, Count: 1, LatencyNS: time.Since(began).Nanoseconds(), CompletedNS: proof.LowCommittedNS}
	samples := append([]disc02Commit{low}, high...)
	tail, err := disc02Append(c, f.pool, s, cell, first+65, cell.History+cell.Live, versions, start)
	return append(samples, tail...), proof, err
}

// Register the new subscriber while a controlled writer is paused at a
// physical commit barrier. Join the writer even when registration fails.
func disc02C9(c context.Context, f *disc02Fixture, reader *pgxpool.Conn, s Store, cell disc02Cell, versions *[256]int64, start time.Time, step func(context.Context) (int, int, error), register func(context.Context) error) ([]disc02Commit, disc02LateProof, error) {
	ctx, cancel := context.WithCancel(c)
	defer cancel()
	ready := make(chan error, 1)
	resume := make(chan struct{})
	type result struct {
		samples []disc02Commit
		proof   disc02LateProof
		err     error
	}
	done := make(chan result, 1)
	go func() {
		first, err := disc02Append(ctx, f.pool, s, cell, cell.History, cell.History+64, versions, start)
		ready <- err
		if err != nil {
			done <- result{err: err}
			return
		}
		select {
		case <-resume:
		case <-ctx.Done():
			done <- result{err: ctx.Err()}
			return
		}
		rest, proof, err := disc02Late(ctx, f, reader, s, cell, versions, start, step)
		done <- result{samples: append(first, rest...), proof: proof, err: err}
	}()
	err := <-ready
	if err == nil {
		err = register(ctx)
	}
	if err != nil {
		cancel()
	} else {
		close(resume)
	}
	res := <-done
	if err != nil {
		return nil, res.proof, err
	}
	return res.samples, res.proof, res.err
}

// Backfill exactly the history visible at registration, with native budget
// and independent source/outbox oracle. Observer overhead remains explicit.
func disc02Backfill(c context.Context, f *disc02Fixture, reader *pgxpool.Conn, r Reactor, cutoff, expected int64) (map[string]any, error) {
	start := time.Now()
	var steps, scanned, inserted, attempts, consumed, wraps, observerNS int64
	for {
		if c.Err() != nil || disc02DiskCaps() != nil {
			return nil, errors.New("backfill deadline or resource cap")
		}
		one, cancel := context.WithTimeout(c, 5*time.Second)
		complete := true
		if f.research {
			rep, err := protoBackfillStep(one, f.pool, r.OrganizationID, r.Name, protoBackfillBudget{MaxScanRows: 512, MaxDeliveries: 64, TxTimeout: 5 * time.Second})
			cancel()
			if err != nil {
				return nil, err
			}
			scanned += int64(rep.ScannedRows)
			inserted += int64(rep.InsertedDeliveries)
			attempts += int64(rep.CandidateAttempts)
			consumed += int64(rep.ConsumedPrefixRows)
			complete = rep.Completed
		} else {
			rep, err := func() (ReactorSeedScanReport, error) {
				tx, err := f.pool.Begin(one)
				if err != nil {
					return ReactorSeedScanReport{}, err
				}
				defer rollbackOwnedTx(one, tx)
				rep, err := seedReactorDeliveriesWithinTx(one, tx, r)
				if err == nil {
					err = tx.Commit(one)
				}
				return rep, err
			}()
			cancel()
			if err != nil {
				return nil, err
			}
			scanned += int64(rep.Scanned)
			inserted += int64(rep.Inserted)
			if rep.Wrapped {
				wraps++
			}
		}
		steps++
		observe := time.Now()
		var source, missing int64
		if err := reader.QueryRow(c, `SELECT count(*),count(*) FILTER (WHERE d.event_id IS NULL)
 FROM es_stored_events e JOIN es_outbox o USING(event_id)
 LEFT JOIN es_reactor_deliveries d ON d.event_id=e.event_id AND d.reactor=$1
 WHERE e.org_id=$2 AND e.event_type='Eligible' AND e.event_id<=$3`, r.Name, r.OrganizationID, cutoff).Scan(&source, &missing); err != nil || source != expected {
			return nil, errors.New("backfill source oracle")
		}
		observerNS += time.Since(observe).Nanoseconds()
		if complete && missing == 0 {
			out := map[string]any{"cutoff": cutoff, "expected": expected, "missing": missing, "steps": steps, "scanned_native_units": scanned, "inserted": inserted, "elapsed_ns": time.Since(start).Nanoseconds(), "observer_ns": observerNS}
			if f.research {
				out["candidate_attempts"] = attempts
				out["consumed_prefix_rows"] = consumed
			} else {
				out["wraps"] = wraps
				out["candidate_attempts"] = "UNAVAILABLE"
			}
			return out, nil
		}
	}
}
