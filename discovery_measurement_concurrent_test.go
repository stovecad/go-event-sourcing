//go:build linux

package eventsourcing

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func disc02Supported(c disc02Cell) bool {
	return disc02ChurnRate(c) != 0 || disc02Serial(c) || c.ID == "C9" && c.Tenants == 1 && c.Subs == 1 && c.Writers == 1 && c.Workers == 1 || c.Tenants == 9 && c.Subs == 8 && c.Match == 100 &&
		(c.ID == "C7" && c.Writers == 4 && c.Workers == 4 || c.ID == "C8" && c.Writers == 1 && c.Workers == 1)
}

func disc02Subscriptions(c disc02Cell) (names, orgs, tenants []string) {
	for tenant := 0; tenant < c.Tenants; tenant++ {
		org := disc02Org
		if c.Tenants > 1 {
			org = fmt.Sprintf("%s-%02d", disc02Org, tenant)
		}
		tenants = append(tenants, org)
		for _, name := range disc02Names(c.Subs) {
			if c.Tenants > 1 {
				name = fmt.Sprintf("%s-%02d", name, tenant)
			}
			names = append(names, name)
			orgs = append(orgs, org)
		}
	}
	return
}

type disc02Batch struct {
	first, count, tenant, stream int
	version                      int64
}

// The same source plan is used for one and four writers. A stream is
// assigned to exactly one writer, irrespective of tenant.
func disc02TenantPlan(c disc02Cell) (history, live []disc02Batch) {
	var cursor [9]int
	var versions [9][256]int64
	first := 0
	phase := func(total int) []disc02Batch {
		var batches []disc02Batch
		add := func(tenant, n int) {
			stream := cursor[tenant] % 256
			batches = append(batches, disc02Batch{first: first, count: n, tenant: tenant, stream: stream, version: versions[tenant][stream]})
			versions[tenant][stream] += int64(n)
			cursor[tenant]++
			first += n
		}
		hot := total * 4 / 5
		for n := hot; n > 0; {
			k := min(n, 64)
			add(0, k)
			n -= k
		}
		var remaining [9]int
		for tenant := 1; tenant < 9; tenant++ {
			remaining[tenant] = (total - hot) / 8
			if tenant <= (total-hot)%8 {
				remaining[tenant]++
			}
		}
		for n := total - hot; n > 0; {
			for tenant := 1; tenant < 9; tenant++ {
				k := min(remaining[tenant], 64)
				if k > 0 {
					add(tenant, k)
					remaining[tenant] -= k
					n -= k
				}
			}
		}
		return batches
	}
	return phase(c.History), phase(c.Live)
}

// Join all workers on both success and cancellation before fixture teardown.
func disc02Workers(c context.Context, workers int, work func(context.Context, int) error) error {
	ctx, cancel := context.WithCancel(c)
	defer cancel()
	done := make(chan error, workers)
	for w := 0; w < workers; w++ {
		go func(w int) {
			err := work(ctx, w)
			if err != nil {
				cancel()
			}
			done <- err
		}(w)
	}
	var first error
	for w := 0; w < workers; w++ {
		if err := <-done; err != nil && first == nil {
			first = err
		}
	}
	return first
}

func disc02AppendPlan(c context.Context, pool *pgxpool.Pool, s Store, cell disc02Cell, history bool, start time.Time) ([]disc02Commit, error) {
	setup, live := disc02TenantPlan(cell)
	batches := live
	if history {
		batches = setup
	}
	_, _, tenants := disc02Subscriptions(cell)
	samples := make([]disc02Commit, len(batches))
	err := disc02Workers(c, cell.Writers, func(ctx context.Context, worker int) error {
		for i, b := range batches {
			if b.stream%cell.Writers != worker {
				continue
			}
			var versions [256]int64
			versions[b.stream] = b.version
			batch, err := disc02AppendFor(ctx, pool, s, cell, b.first, b.first+b.count, &versions, start, tenants[b.tenant], b.stream)
			if err != nil {
				return err
			}
			samples[i] = batch[0]
		}
		return ctx.Err()
	})
	return samples, err
}

// Rotate keys fairly; at most one operation per key per cycle. Each
// transaction is still handled by the original algorithm and native budget.
func disc02Tasks(c context.Context, workers, count, rotation int, task func(context.Context, int) (int, int, error)) (int, int, error) {
	scanned, inserted := make([]int, workers), make([]int, workers)
	err := disc02Workers(c, workers, func(ctx context.Context, worker int) error {
		for i := worker; i < count; i += workers {
			if err := ctx.Err(); err != nil {
				return err
			}
			one, cancel := context.WithTimeout(ctx, 5*time.Second)
			sc, ins, err := task(one, (i+rotation)%count)
			cancel()
			if err != nil {
				return err
			}
			scanned[worker] += sc
			inserted[worker] += ins
		}
		return ctx.Err()
	})
	sc, ins := 0, 0
	for i := range scanned {
		sc += scanned[i]
		ins += inserted[i]
	}
	return sc, ins, err
}

func TestDisc02TenantPlanAndTasks(t *testing.T) {
	c := disc02Cell{ID: "C7", History: 10000, Live: 1000, Subs: 8, Match: 100, Tenants: 9, Writers: 4, Workers: 4}
	history, live := disc02TenantPlan(c)
	other := c
	other.ID, other.Writers, other.Workers = "C8", 1, 1
	h2, l2 := disc02TenantPlan(other)
	if fmt.Sprint(history, live) != fmt.Sprint(h2, l2) {
		t.Fatal("concurrency changed source plan")
	}
	var versions [9][256]int64
	first := 0
	for phase, batches := range [][]disc02Batch{history, live} {
		var counts [9]int
		for _, b := range batches {
			if b.first != first || b.count < 1 || b.count > 64 || b.version != versions[b.tenant][b.stream] {
				t.Fatal("invalid deterministic batch", b)
			}
			versions[b.tenant][b.stream] += int64(b.count)
			counts[b.tenant] += b.count
			first += b.count
		}
		total := c.History
		if phase == 1 {
			total = c.Live
		}
		if counts[0] != total*4/5 {
			t.Fatal("hot tenant mismatch", counts)
		}
		for _, n := range counts[1:] {
			if n != total/40 {
				t.Fatal("cold tenant mismatch", counts)
			}
		}
	}
	if first != c.History+c.Live {
		t.Fatal("source cardinality")
	}
	names, orgs, tenants := disc02Subscriptions(c)
	if len(names) != 72 || len(orgs) != 72 || len(tenants) != 9 || names[0] == names[8] || orgs[0] == orgs[8] {
		t.Fatal("tenant subscriptions")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	seen := make([]bool, 72)
	sc, ins, err := disc02Tasks(ctx, 4, len(seen), 7, func(_ context.Context, i int) (int, int, error) {
		seen[i] = true
		return 2, 1, nil
	})
	if err != nil || sc != 144 || ins != 72 {
		t.Fatal("worker accounting", sc, ins, err)
	}
	for _, ok := range seen {
		if !ok {
			t.Fatal("worker omitted key")
		}
	}
}
