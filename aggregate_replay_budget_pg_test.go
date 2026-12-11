package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func replayBudget(events int, eventBytes, pageBytes int64) AggregateReplayBudget {
	return AggregateReplayBudget{
		MaxEvents: events, MaxEventBytes: eventBytes,
		MaxPageBytes: pageBytes, PageTimeout: 5 * time.Second,
	}
}

func TestESGO01o_BudgetedReplayNewStreamAndOrphanFailClosed(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("budgeted-new-aggregate")
	store := fixtureStore()
	root := newReplayMemberRoot(t, key, store.Registry)
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	p, err := ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root,
		replayBudget(8, 1024, 4096), nil)
	if err != nil || !p.Complete || p.HeadVersion != 0 ||
		p.ToVersion != 0 || p.Applied != 0 || root.Version() != 0 {
		t.Fatalf("never-created aggregate rejected: p=%+v err=%v", p, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	orphan := fixtureKey("budgeted-orphan")
	commitFixture(t, pool, orphan, 0, "budgeted-orphan-commit", invite("reader"))
	if _, err := pool.Exec(ctx, "DELETE FROM es_outbox"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM es_stream_heads WHERE org_id=$1 "+
		"AND aggregate_type=$2 AND aggregate_id=$3", orphan.OrganizationID,
		orphan.AggregateType, orphan.AggregateID); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	poisonRoot := newReplayMemberRoot(t, orphan, store.Registry)
	got, err := ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, poisonRoot,
		replayBudget(8, 1024, 4096), nil)
	if !errors.Is(err, ErrEventGap) || got.Applied != 0 || poisonRoot.Version() != 0 {
		t.Fatalf("orphan accepted as new aggregate: progress=%+v err=%v", got, err)
	}
}

func TestESGO01o_OversizeStoredJSONNeverReachesReducerOrRoot(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("budgeted-oversize")
	store := fixtureStore()
	// Database holds valid JSONB, larger than the explicit per-event
	// transfer budget. The CASE in the SELECT transmits SQL NULL instead
	// of this payload and returns only its length.
	payload, err := json.Marshal(map[string]string{
		"role": "reader", "data": strings.Repeat("x", 2<<20),
	})
	if err != nil {
		t.Fatal(err)
	}
	commitFixture(t, pool, key, 0, "budgeted-oversize-commit",
		Event{Type: "MembershipInvited", SchemaVersion: 1, Payload: payload})
	root := newReplayMemberRoot(t, key, store.Registry)
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got, err := ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root,
		replayBudget(8, 64<<10, 128<<10), nil)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrReplayBudgetExceeded) || got.Applied != 0 ||
		root.Version() != 0 {
		t.Fatalf("oversized event applied: got=%+v err=%v", got, err)
	}
	state, err := root.State()
	if err != nil || state.Seen != 0 || state.Role != "" {
		t.Fatalf("oversized event mutated state: %+v err=%v", state, err)
	}
	t.Logf("budgeted oversize 2MiB PG JSONB rejected, client TotalAlloc delta=%d bytes (observational, not RSS)",
		after.TotalAlloc-before.TotalAlloc)
}

func TestStoreAppendEnforcesCanonicalEventByteLimit(t *testing.T) {
	pool := poolForTest(t)
	store := Store{Registry: NewRegistry()}
	key := fixtureKey("canonical-append-limit")
	const canonicalEmpty = `{"role": ""}`
	atLimit := invite(strings.Repeat("x", int(MaxAggregateReplayEventBytes)-len(canonicalEmpty)))
	tooLarge := invite(strings.Repeat("x", int(MaxAggregateReplayEventBytes)-len(canonicalEmpty)+1))
	if err := store.Registry.Register(atLimit.Type, 1, func(json.RawMessage) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if int64(len(tooLarge.Payload)) != MaxAggregateReplayEventBytes {
		t.Fatal("fixture must be accepted by a raw-byte-only size check")
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := store.AppendWithinTx(ctx, tx, key, 0, EventMetadata{CommitID: "canonical-exact-limit", CommandID: "exact-limit", ActorID: "actor"}, []Event{atLimit}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	meta := EventMetadata{CommitID: "canonical-oversize", CommandID: "canonical-oversize", ActorID: "actor"}
	stored, err := store.AppendWithinTx(ctx, tx, key, 1, meta, []Event{invite("reader"), tooLarge})
	if stored != nil || !errors.Is(err, ErrReplayBudgetExceeded) {
		t.Fatalf("oversized JSONB returned %d events, err=%v", len(stored), err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if head, events, outbox, _ := state(t, pool, key); head != 1 || events != 1 || outbox != 1 {
		t.Fatalf("rollback left a partial append: head=%d events=%d outbox=%d", head, events, outbox)
	}

	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	called := false
	stored, mapped, err := store.AppendWithIntegrationWithinTx(ctx, tx, key, 1, meta, []Event{tooLarge}, IntegrationMapping{
		ProducerContext: "test",
		Map: func(EventEnvelope) ([]IntegrationEvent, error) {
			called = true
			return nil, nil
		},
	})
	if stored != nil || mapped != nil || called || !errors.Is(err, ErrReplayBudgetExceeded) {
		t.Fatalf("integration path returned %d events and %d messages, mapped=%t err=%v", len(stored), len(mapped), called, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// Older binaries could store this event. The canonical budgeted path still
	// fails closed, while the count-only compatibility reader can recover it.
	if _, err := pool.Exec(ctx, `WITH legacy AS (
 INSERT INTO es_stored_events(org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,payload,commit_id,event_ordinal,command_id,actor_id)
 VALUES($1,$2,$3,2,$4,1,$5::jsonb,'legacy',0,'legacy','actor') RETURNING event_id
) INSERT INTO es_outbox(event_id) SELECT event_id FROM legacy`,
		key.OrganizationID, key.AggregateType, key.AggregateID, tooLarge.Type, string(tooLarge.Payload)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE es_stream_heads SET head_version=2 WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3`,
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	root, err := NewAggregateRoot(key, 0, func(state int) (int, error) { return state, nil }, store.Registry)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.AddPartial(AggregatePartial[int]{Name: "counter", Handlers: map[EventSignature]AggregateReducer[int]{
		{Type: atLimit.Type, SchemaVersion: 1}: func(state *int, _ json.RawMessage) error {
			*state = *state + 1
			return nil
		},
	}}); err != nil {
		t.Fatal(err)
	}
	budget := replayBudget(1, MaxAggregateReplayEventBytes, MaxAggregateReplayPageBytes)
	budget.PageTimeout = 30 * time.Second
	if page, err := ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root, budget, nil); err != nil || page.Applied != 1 || page.PayloadBytes != MaxAggregateReplayEventBytes {
		t.Fatalf("exact limit was not replayable: %+v err=%v", page, err)
	}
	if page, err := ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root, budget, nil); !errors.Is(err, ErrReplayBudgetExceeded) || page.Applied != 0 || root.Version() != 1 {
		t.Fatalf("oversized legacy event was applied: %+v root=%d err=%v", page, root.Version(), err)
	}
	legacy, err := store.LoadStreamPageWithinTx(ctx, tx, key, 1, 1)
	if err != nil || len(legacy) != 1 || int64(len(legacy[0].Payload)) != MaxAggregateReplayEventBytes+1 {
		t.Fatalf("oversized legacy event was not recoverable: len=%d err=%v", len(legacy), err)
	}
}

func TestESGO01o_CumulativePageBudgetRejectsWithoutPartialState(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("budgeted-cumulative")
	store := fixtureStore()
	long := strings.Repeat("p", 2048)
	payload, err := json.Marshal(map[string]string{"role": "reader", "data": long})
	if err != nil {
		t.Fatal(err)
	}
	commitFixture(t, pool, key, 0, "budgeted-cumulative-commit",
		Event{Type: "MembershipInvited", SchemaVersion: 1, Payload: payload},
		Event{Type: "MembershipInvited", SchemaVersion: 1, Payload: payload})
	root := newReplayMemberRoot(t, key, store.Registry)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	p, err := ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root,
		replayBudget(2, 4096, 3000), nil)
	if !errors.Is(err, ErrReplayBudgetExceeded) || p.Applied != 0 || root.Version() != 0 {
		t.Fatalf("cumulative byte limit leaked partial root: %+v err=%v", p, err)
	}
	p, err = ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root,
		replayBudget(2, 4096, 8000), nil)
	if err != nil || !p.Complete || p.Applied != 2 || p.PayloadBytes < 4000 ||
		p.PayloadBytes > 8000 || root.Version() != 2 {
		t.Fatalf("valid larger page rejected: %+v err=%v", p, err)
	}
}

func TestESGO01o_OneSnapshotHeadEvenWhenWriterCommitsDuringReducer(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("budgeted-concurrent-append")
	first := commitFixture(t, pool, key, 0, "budgeted-concurrent-first", invite("first"))[0]
	store := fixtureStore()
	root, err := NewAggregateRoot(key, replayMemberState{},
		func(s replayMemberState) (replayMemberState, error) { return s, nil }, store.Registry)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	if err := root.AddPartial(AggregatePartial[replayMemberState]{
		Name: "slow-pure-reducer",
		Handlers: map[EventSignature]AggregateReducer[replayMemberState]{
			{Type: "MembershipInvited", SchemaVersion: 1}: func(s *replayMemberState, payload json.RawMessage) error {
				var value struct {
					Role string `json:"role"`
				}
				if err := json.Unmarshal(payload, &value); err != nil {
					return err
				}
				if value.Role == "first" {
					select {
					case <-entered:
					default:
						close(entered)
					}
					<-release
				}
				s.Role = value.Role
				s.Seen++
				return nil
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	reader, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Rollback(ctx)
	type answer struct {
		p   AggregateReplayPage
		err error
	}
	done := make(chan answer, 1)
	go func() {
		p, e := ReplayAggregatePageBudgetedWithinTx(ctx, reader, store, root,
			replayBudget(2, 4096, 8192), nil)
		done <- answer{p, e}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("reducer did not enter after reading the first committed page")
	}
	if err := appendWithDeadline(pool, key, 1, "budgeted-concurrent-next", invite("second")); err != nil {
		close(release)
		t.Fatalf("read-only aggregate replay blocked same-stream writer: %v", err)
	}
	close(release)
	select {
	case got := <-done:
		if got.err != nil || !got.p.Complete || got.p.Applied != 1 ||
			got.p.HeadVersion != 1 || got.p.ToVersion != 1 || root.Version() != 1 {
			t.Fatalf("head observed after concurrent COMMIT, not from page snapshot: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("replay reducer did not return")
	}
	if err := reader.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// In-memory completion at observed head=1 is NOT authorization to
	// append to head=1 once another writer has committed head=2.
	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.AppendWithinTx(ctx, writer, key, 1,
		EventMetadata{CommitID: "budgeted-stale-writer", CommandID: "budgeted-stale-cmd", ActorID: "admin_A"},
		[]Event{invite("wrong")})
	if !errors.Is(err, ErrVersionConflict) {
		_ = writer.Rollback(ctx)
		t.Fatalf("stale postreplay CAS was accepted: err=%v", err)
	}
	if err := writer.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	next, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Rollback(ctx)
	progress, err := ReplayAggregatePageBudgetedWithinTx(ctx, next, store, root,
		replayBudget(2, 4096, 8192), nil)
	if err != nil || !progress.Complete || progress.Applied != 1 ||
		progress.HeadVersion != 2 || root.Version() != 2 {
		t.Fatalf("new page did not catch up: progress=%+v err=%v", progress, err)
	}
	if first.EventID == 0 {
		t.Fatal("invalid initial committed identity")
	}
}

func TestESGO01o_MixedSizesThousandsOfEventsAndObservableResources(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("budgeted-mixed-large-stream")
	const total = 3072
	if _, err := pool.Exec(ctx, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) "+
		"VALUES($1,$2,$3,$4)", key.OrganizationID, key.AggregateType, key.AggregateID, total); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO es_stored_events("+
		"org_id,aggregate_type,aggregate_id,stream_version,event_type,event_schema_version,"+
		"payload,commit_id,event_ordinal,command_id,actor_id) "+
		"SELECT $1,$2,$3,n,'MembershipInvited',1,"+
		"jsonb_build_object('role','reader','padding',repeat('x',"+
		"CASE WHEN n%23=0 THEN 4096 ELSE 384 END)), "+
		"$4,n,'budgeted-mixed-cmd','admin_A' "+
		"FROM generate_series(1,$5::integer) n",
		key.OrganizationID, key.AggregateType, key.AggregateID, "budgeted-mixed-commit", total); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO es_outbox(event_id) SELECT event_id "+
		"FROM es_stored_events WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3",
		key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
		t.Fatal(err)
	}
	store := fixtureStore()
	root := newReplayMemberRoot(t, key, store.Registry)
	b := replayBudget(32, 8<<10, 48<<10)
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	started := time.Now()
	var maxPayload int64
	pages := 0
	for root.Version() < total {
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		if err != nil {
			t.Fatal(err)
		}
		progress, err := ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root, b, nil)
		_ = tx.Rollback(ctx)
		if err != nil {
			t.Fatalf("mixed page #%d version %d failed: %v", pages, root.Version(), err)
		}
		if progress.Applied < 1 || progress.Applied > 32 ||
			progress.PayloadBytes > b.MaxPageBytes ||
			progress.HeadVersion != total {
			t.Fatalf("mixed source budget/head violation: %+v", progress)
		}
		if progress.PayloadBytes > maxPayload {
			maxPayload = progress.PayloadBytes
		}
		pages++
	}
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	state, err := root.State()
	if err != nil || state.Seen != total || root.Version() != total {
		t.Fatalf("mixed bounded stream lost events: state=%+v version=%d err=%v", state, root.Version(), err)
	}
	var events, outbox int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_stored_events").Scan(&events); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM es_outbox").Scan(&outbox); err != nil {
		t.Fatal(err)
	}
	if events != total || outbox != total {
		t.Fatalf("replay had side effects: stored=%d outbox=%d", events, outbox)
	}
	t.Logf("budgeted 3072 mixed-size events: pages=%d maxJSONBytesPerPage=%d elapsed=%v Go_TotalAlloc_delta=%d Go_HeapAlloc_after=%d Go_HeapSys_after=%d NumGC_delta=%d (observations, not production RSS/SLO)",
		pages, maxPayload, time.Since(started), after.TotalAlloc-before.TotalAlloc,
		after.HeapAlloc, after.HeapSys, after.NumGC-before.NumGC)
}

func TestESGO01o_InvalidBudgetAndCanceledRequestLeaveRootUntouched(t *testing.T) {
	key := fixtureKey("budgeted-validation")
	store := fixtureStore()
	root := newReplayMemberRoot(t, key, store.Registry)
	for _, budget := range []AggregateReplayBudget{
		{},
		replayBudget(0, 512, 1024),
		replayBudget(MaxProjectionPageEvents+1, 512, 1024),
		replayBudget(1, MaxAggregateReplayEventBytes+1, 1024),
		replayBudget(1, 1024, MaxAggregateReplayPageBytes+1),
		{MaxEvents: 1, MaxEventBytes: 1024, MaxPageBytes: 2048, PageTimeout: 0},
		{MaxEvents: 1, MaxEventBytes: 1024, MaxPageBytes: 2048, PageTimeout: time.Minute + time.Second},
	} {
		if _, err := ReplayAggregatePageBudgetedWithinTx(ctx, nil, store, root, budget, nil); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid budget accepted: %+v err=%v", budget, err)
		}
	}
	pool := poolForTest(t)
	commitFixture(t, pool, key, 0, "budgeted-cancel-commit", invite("reader"))
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	progress, err := ReplayAggregatePageBudgetedWithinTx(canceled, tx, store, root,
		replayBudget(1, 4096, 4096), nil)
	if !errors.Is(err, context.Canceled) || progress.Applied != 0 || root.Version() != 0 {
		t.Fatalf("cancel mutated root: progress=%+v err=%v", progress, err)
	}
}

func TestESGO01o_ExpiredDeadlineAfterSlowReducerDoesNotPromoteState(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("budgeted-slow-reducer")
	commitFixture(t, pool, key, 0, "budgeted-slow-reducer-commit", invite("reader"))
	store := fixtureStore()
	root, err := NewAggregateRoot(key, replayMemberState{},
		func(state replayMemberState) (replayMemberState, error) { return state, nil },
		store.Registry)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	if err := root.AddPartial(AggregatePartial[replayMemberState]{
		Name: "delayed",
		Handlers: map[EventSignature]AggregateReducer[replayMemberState]{
			{Type: "MembershipInvited", SchemaVersion: 1}: func(st *replayMemberState, _ json.RawMessage) error {
				calls++
				// Reducer is deliberately non-cooperative. The library
				// cannot interrupt arbitrary Go code, but MUST check
				// deadline before promoting staged domain state.
				time.Sleep(180 * time.Millisecond)
				st.Seen++
				return nil
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	b := replayBudget(1, 4096, 4096)
	b.PageTimeout = 60 * time.Millisecond
	progress, err := ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, root, b, nil)
	if !errors.Is(err, context.DeadlineExceeded) || progress.Applied != 0 ||
		calls != 1 || root.Version() != 0 {
		t.Fatalf("late reducer applied state despite expired budget: %+v calls=%d err=%v",
			progress, calls, err)
	}
	state, err := root.State()
	if err != nil || state.Seen != 0 {
		t.Fatalf("timed-out reducer retained partial domain state: %+v err=%v", state, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	newTx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer newTx.Rollback(ctx)
	b.PageTimeout = time.Second
	retry, err := ReplayAggregatePageBudgetedWithinTx(ctx, newTx, store, root, b, nil)
	if err != nil || !retry.Complete || retry.Applied != 1 ||
		calls != 2 || root.Version() != 1 {
		t.Fatalf("deadline retry did not recover committed event: %+v calls=%d err=%v",
			retry, calls, err)
	}
}
