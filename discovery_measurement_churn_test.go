//go:build linux

package eventsourcing

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func disc02ChurnRate(cell disc02Cell) int {
	if cell.History != 10000 || cell.Tenants != 1 || cell.Writers != 1 || cell.Workers != 1 || cell.Subs != 8 || cell.Match != 100 {
		return 0
	}
	if cell.ID == "C10a" && cell.Live == 7500 {
		return 25
	}
	if cell.ID == "C10b" && cell.Live == 10000 {
		return 100
	}
	return 0
}

// The native worker runs independently while the writer offers fixed-size
// batches at a monotonic schedule. The observer is owned by the writer
// goroutine, so it never shares a pgx connection concurrently.
func disc02Churn(cell disc02Cell, names, orgs []string, f *disc02Fixture, reader *pgxpool.Conn, s Store, versions *[256]int64, start time.Time, step func(context.Context) (int, int, error)) ([]disc02Commit, *disc02Observations, map[string]any, error) {
	rate := disc02ChurnRate(cell)
	window := time.Duration(cell.Live) * time.Second / time.Duration(rate)
	began := time.Now()
	ctx, cancel := context.WithDeadline(context.Background(), began.Add(window))
	defer cancel()
	type counts struct {
		cycles, scanned, inserted int64
		err                       error
	}
	done := make(chan counts, 1)
	go func() {
		var result counts
		defer func() { done <- result }()
		for ctx.Err() == nil {
			if err := disc02DiskCaps(); err != nil {
				result.err = err
				cancel()
				return
			}
			sc, ins, err := step(ctx)
			if err != nil {
				if ctx.Err() == nil {
					result.err = err
					cancel()
				}
				return
			}
			result.cycles++
			result.scanned += int64(sc)
			result.inserted += int64(ins)
		}
	}()
	o := newDisc02Observations(cell, names, nil)
	var samples []disc02Commit
	var backlog []map[string]any
	var observerNS int64
	committed := 0
	var runErr error
	poll := func() error {
		at := time.Now()
		defer func() { observerNS += time.Since(at).Nanoseconds() }()
		if err := o.poll(ctx, reader, 0, start); err != nil {
			return err
		}
		v, err := disc02Check(ctx, reader, names, orgs)
		if err != nil {
			return err
		}
		var queued int64
		if f.research {
			if err := reader.QueryRow(ctx, "SELECT count(*) FROM es_proto_discovery_queue").Scan(&queued); err != nil {
				return err
			}
		}
		var pending int64
		if *disc02Lane == "kernel" {
			if err := reader.QueryRow(ctx, "SELECT count(*) FROM es_reactor_deliveries WHERE status<>'delivered'").Scan(&pending); err != nil {
				return err
			}
		}
		backlog = append(backlog, map[string]any{"elapsed_ns": time.Since(began).Nanoseconds(), "missing_pairs": v.Missing, "queue_events": queued, "pending_pairs": pending, "committed": committed})
		// Conservative pair backlog cap, stronger than an event-only cap.
		if v.Extra != 0 || v.Expected > 1100000 || v.Actual > 1100000 || v.Missing+pending > 10000 || queued > 10000 {
			return errors.New("churn backlog or coverage cap")
		}
		return nil
	}
	for first := cell.History; first < cell.History+cell.Live; {
		n := min(64, cell.History+cell.Live-first)
		target := began.Add(time.Duration(first-cell.History) * time.Second / time.Duration(rate))
		timer := time.NewTimer(max(0, time.Until(target)))
		select {
		case <-ctx.Done():
			timer.Stop()
			runErr = ctx.Err()
		case <-timer.C:
		}
		if runErr != nil {
			break
		}
		part, err := disc02Append(ctx, f.pool, s, cell, first, first+n, versions, start)
		if err != nil {
			runErr = err
			break
		}
		samples = append(samples, part...)
		o.addCommits(part)
		committed += n
		first += n
		if err := poll(); err != nil {
			runErr = err
			break
		}
	}
	if runErr == nil && committed == cell.Live {
		// Continue native workers until the fixed window ends. Last
		// observations and exact identity validation occur during drain.
		<-ctx.Done()
	}
	elapsed := time.Since(began)
	cancel()
	worker := <-done
	if worker.err != nil {
		runErr = worker.err
	}
	if runErr == nil && (committed != cell.Live || elapsed < window) {
		runErr = errors.New("churn observation window incomplete")
	}
	status := "COMPLETE"
	if runErr != nil {
		status = "CENSORED"
	}
	report := map[string]any{
		"status": status, "target_events_per_second": rate, "target_window_ns": window.Nanoseconds(),
		"elapsed_ns": elapsed.Nanoseconds(), "committed_acknowledged_events": committed,
		"achieved_events_per_second": float64(committed) / elapsed.Seconds(),
		"observer_ns":                observerNS, "worker_cycles": worker.cycles, "scanned_native_units": worker.scanned,
		"inserted": worker.inserted, "backlog_samples": backlog,
		"backlog_cap": "10000 missing+pending pairs and 10000 queue events, sampled after each committed batch",
	}
	if runErr != nil {
		report["error"] = runErr.Error()
	}
	return samples, o, report, runErr
}

func TestDisc02ChurnRates(t *testing.T) {
	c := disc02Cell{ID: "C10a", History: 10000, Live: 7500, Subs: 8, Match: 100, Tenants: 1, Writers: 1, Workers: 1}
	if disc02ChurnRate(c) != 25 {
		t.Fatal("C10a")
	}
	c.ID, c.Live = "C10b", 10000
	if disc02ChurnRate(c) != 100 {
		t.Fatal("C10b")
	}
	c.Live++
	if disc02ChurnRate(c) != 0 {
		t.Fatal("row cap not enforced")
	}
}
