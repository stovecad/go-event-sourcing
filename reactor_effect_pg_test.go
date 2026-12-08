package eventsourcing

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestESGO01l_StableEffectKeyIsNotLeaseOrAttemptDependent(t *testing.T) {
	first, err := ReactorIdempotencyKey("org_A", "mail-reactor", 42)
	if err != nil || !strings.HasPrefix(first, "sc-es-v1-") || len(first) != len("sc-es-v1-")+64 {
		t.Fatalf("invalid stable provider key: key=%q err=%v", first, err)
	}
	again, err := ReactorIdempotencyKey("org_A", "mail-reactor", 42)
	if err != nil || first != again {
		t.Fatalf("same delivery identity produced different keys: %q / %q err=%v", first, again, err)
	}
	for _, candidate := range [][3]string{
		{"org_B", "mail-reactor", "42"},
		{"org_A", "other-reactor", "42"},
		{"org_A", "mail-reactor", "43"},
		{"a", "bc", "42"},
		{"ab", "c", "42"},
	} {
		eventID := int64(42)
		if candidate[2] == "43" {
			eventID++
		}
		key, err := ReactorIdempotencyKey(candidate[0], candidate[1], eventID)
		if err != nil || key == first {
			t.Fatalf("other identity aliased first key: identity=%v key=%q err=%v", candidate, key, err)
		}
	}
	left, _ := ReactorIdempotencyKey("a", "bc", 42)
	right, _ := ReactorIdempotencyKey("ab", "c", 42)
	if left == right {
		t.Fatal("length-delimited tuple hashing collided")
	}
	for _, input := range []struct {
		org, reactor string
		eventID      int64
	}{
		{"", "r", 1}, {"o", "", 1}, {"o", "r", 0},
		{"o", "r", -1}, {"o", strings.Repeat("r", 129), 1},
	} {
		if key, err := ReactorIdempotencyKey(input.org, input.reactor, input.eventID); key != "" ||
			!errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("invalid idempotency identity accepted: %+v key=%q err=%v", input, key, err)
		}
	}
}

func TestESGO01l_RenewPreventsOverlappingDeliveryAndCannotRenewAfterACK(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("effect-renew")
	commitFixture(t, pool, key, 0, "effect-renew-commit", invite("reader"))

	entered := make(chan ReactorDelivery, 1)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	firstCalls := 0
	workerA := fixtureReactor("effect-renew-subscriber", nil)
	workerA.LeaseDuration = 5 * time.Second
	workerA.HandleDelivery = func(_ context.Context, envelope EventEnvelope, delivery ReactorDelivery) error {
		if envelope.Key != key || delivery.Attempt != 1 {
			return errors.New("unexpected delivery identity")
		}
		firstCalls++
		entered <- delivery
		<-release
		return nil
	}
	outcome := make(chan error, 1)
	go func() {
		got, err := workerA.TickOnce(ctx, pool)
		if err == nil && (!got.Delivered || got.Attempt != 1) {
			err = ErrInvalidEvent
		}
		outcome <- err
	}()

	var active ReactorDelivery
	select {
	case active = <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first handler did not start")
	}
	// Simulate a slow handler nearing expiry, then manually renew using
	// the token-bound capability delivered to THIS handler.
	if _, err := pool.Exec(ctx, "UPDATE es_reactor_deliveries SET lease_until=clock_timestamp()+interval '1 second' "+
		"WHERE reactor=$1 AND event_id=$2 AND status='inflight'",
		workerA.Name, active.eventID); err != nil {
		t.Fatal(err)
	}
	if err := active.Renew(ctx); err != nil {
		t.Fatalf("valid active lease renewal denied: %v", err)
	}
	var prolonged bool
	if err := pool.QueryRow(ctx, "SELECT lease_until>clock_timestamp()+interval '3 seconds' "+
		"FROM es_reactor_deliveries WHERE reactor=$1 AND event_id=$2",
		workerA.Name, active.eventID).Scan(&prolonged); err != nil || !prolonged {
		t.Fatalf("renewed lease not extended: prolonged=%v err=%v", prolonged, err)
	}
	workerB := fixtureReactor(workerA.Name, nil)
	workerB.LeaseDuration = workerA.LeaseDuration
	secondCalls := 0
	workerB.HandleDelivery = func(_ context.Context, _ EventEnvelope, _ ReactorDelivery) error {
		secondCalls++
		return nil
	}
	noClaim, err := workerB.TickOnce(ctx, pool)
	if err != nil || noClaim.Claimed || secondCalls != 0 {
		t.Fatalf("unexpired renewed lease was stolen: %+v err=%v calls=%d", noClaim, err, secondCalls)
	}
	close(release)
	select {
	case err := <-outcome:
		if err != nil {
			t.Fatalf("renewed first handler did not ACK: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("renewed handler did not finish")
	}
	if err := active.Renew(ctx); !errors.Is(err, ErrReactorLeaseLost) {
		t.Fatalf("already ACKed delivery could renew: %v", err)
	}
	if firstCalls != 1 || secondCalls != 0 {
		t.Fatalf("duplicate handler after lease renewal: first=%d second=%d", firstCalls, secondCalls)
	}
}

func TestESGO01l_ProviderDedupSurvivesLeaseExpiryAndLostACK(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("effect-dedup")
	commitFixture(t, pool, key, 0, "effect-dedup-commit", invite("reader"))

	// A provider with an ATOMIC idempotency ledger suppresses the second
	// external effect. This is a mock of provider behavior, not a guarantee
	// offered by the reactor itself or by PostgreSQL lease tokens.
	type provider struct {
		mu      sync.Mutex
		seen    map[string]bool
		effects int
	}
	external := &provider{seen: make(map[string]bool)}
	applyProvider := func(idempotencyKey string) {
		external.mu.Lock()
		defer external.mu.Unlock()
		if !external.seen[idempotencyKey] {
			external.seen[idempotencyKey] = true
			external.effects++
		}
	}
	started := make(chan ReactorDelivery, 1)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	a := fixtureReactor("effect-dedup-reactor", nil)
	a.LeaseDuration = 5 * time.Second
	a.HandleDelivery = func(_ context.Context, event EventEnvelope, delivery ReactorDelivery) error {
		if event.Key != key || delivery.Attempt != 1 {
			return errors.New("first lease wrong scope/attempt")
		}
		applyProvider(delivery.IdempotencyKey)
		started <- delivery
		// Pretend worker A ran the external effect, then paused before ACK.
		<-release
		return nil
	}
	type result struct {
		report ReactorTickReport
		err    error
	}
	doneA := make(chan result, 1)
	go func() {
		rep, err := a.TickOnce(ctx, pool)
		doneA <- result{report: rep, err: err}
	}()
	var stale ReactorDelivery
	select {
	case stale = <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("effect succeeded but first worker did not block before ACK")
	}

	// Simulate lease expiry / process pause while effect already succeeded.
	if _, err := pool.Exec(ctx, "UPDATE es_reactor_deliveries SET lease_until=clock_timestamp()-interval '1 second' "+
		"WHERE reactor=$1 AND event_id=$2 AND status='inflight'", a.Name, stale.eventID); err != nil {
		t.Fatal(err)
	}
	if err := stale.Renew(ctx); !errors.Is(err, ErrReactorLeaseLost) {
		t.Fatalf("expired owner incorrectly reacquired lease: %v", err)
	}

	b := fixtureReactor(a.Name, nil)
	b.LeaseDuration = a.LeaseDuration
	var retryKey string
	b.HandleDelivery = func(_ context.Context, event EventEnvelope, delivery ReactorDelivery) error {
		if event.Key != key || delivery.Attempt != 2 {
			return errors.New("retry wrong scope/attempt")
		}
		retryKey = delivery.IdempotencyKey
		applyProvider(delivery.IdempotencyKey)
		return nil
	}
	retry, err := b.TickOnce(ctx, pool)
	if err != nil || !retry.Claimed || !retry.Delivered || retry.Attempt != 2 {
		t.Fatalf("second worker failed to claim expired first lease: %+v err=%v", retry, err)
	}
	close(release)
	select {
	case lost := <-doneA:
		if !errors.Is(lost.err, ErrReactorLeaseLost) || !lost.report.Claimed ||
			lost.report.EventID != retry.EventID {
			t.Fatalf("stale first worker acknowledged after second takeover: %+v", lost)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stale handler did not finish")
	}
	if retryKey == "" || retryKey != stale.IdempotencyKey {
		t.Fatalf("provider key changed across retries: first=%q second=%q",
			stale.IdempotencyKey, retryKey)
	}
	external.mu.Lock()
	effects, uniqueKeys := external.effects, len(external.seen)
	external.mu.Unlock()
	if effects != 1 || uniqueKeys != 1 {
		t.Fatalf("non-idempotent duplicate effect: provider effects=%d keys=%d", effects, uniqueKeys)
	}
	var status string
	var attempts int
	if err := pool.QueryRow(ctx, "SELECT status,attempts FROM es_reactor_deliveries "+
		"WHERE reactor=$1 AND event_id=$2", b.Name, retry.EventID).Scan(&status, &attempts); err != nil ||
		status != "delivered" || attempts != 2 {
		t.Fatalf("delivery ACK/attempts: status=%q attempts=%d err=%v", status, attempts, err)
	}
	_, events, outbox, _ := state(t, pool, key)
	if events != 1 || outbox != 1 {
		t.Fatalf("retry modified canonical event/outbox: events=%d outbox=%d", events, outbox)
	}
}

func TestESGO01l_RejectAmbiguousHandlersAndCanceledLeaseRenew(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("effect-configuration")
	commitFixture(t, pool, key, 0, "effect-configuration-commit", invite("reader"))
	missing := fixtureReactor("effect-missing-handler", nil)
	if _, err := missing.TickOnce(ctx, pool); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("missing callback allowed: %v", err)
	}
	ambiguous := fixtureReactor("effect-ambiguous-handler", func(context.Context, EventEnvelope) error { return nil })
	ambiguous.HandleDelivery = func(context.Context, EventEnvelope, ReactorDelivery) error { return nil }
	if _, err := ambiguous.TickOnce(ctx, pool); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("both callbacks configured: %v", err)
	}
	active := fixtureReactor("effect-canceled-renew", nil)
	active.HandleDelivery = func(ctx context.Context, _ EventEnvelope, delivery ReactorDelivery) error {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if err := delivery.Renew(canceled); !errors.Is(err, context.Canceled) {
			return errors.New("canceled lease renewal unexpectedly accepted")
		}
		wrongTenant := delivery
		wrongTenant.organizationID = "org_B"
		if err := wrongTenant.Renew(ctx); !errors.Is(err, ErrReactorLeaseLost) {
			return errors.New("foreign-tenant lease renewal accepted")
		}
		if err := delivery.Renew(ctx); err != nil {
			return err
		}
		return nil
	}
	delivered, err := active.TickOnce(ctx, pool)
	if err != nil || !delivered.Delivered {
		t.Fatalf("valid delivery after denied renew: %+v err=%v", delivered, err)
	}
}
