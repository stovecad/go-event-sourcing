package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Each generation has a physically distinct read-model row, rather than
// sharing the live es_test_member_view used by the baseline projector tests.
func fixtureGenerationProjector(generation int) Projector {
	p := Projector{Name: "membership-generation", Generation: generation,
		AggregateType: "OrganizationMembership", Store: fixtureStore()}
	p.Apply = func(ctx context.Context, tx pgx.Tx, key AggregateKey, events []EventEnvelope) error {
		var status, role string
		var version int64
		err := tx.QueryRow(ctx, "SELECT status,role,last_version FROM es_test_gen_view "+
			"WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND generation=$4",
			key.OrganizationID, key.AggregateType, key.AggregateID, generation).Scan(&status, &role, &version)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		for _, e := range events {
			if e.StreamVersion != version+1 {
				return ErrEventGap
			}
			var payload struct {
				Role string `json:"role"`
			}
			if err := json.Unmarshal(e.Payload, &payload); err != nil {
				return err
			}
			switch e.Type {
			case "MembershipInvited":
				if status != "" {
					return ErrInvalidEvent
				}
				status, role = "invited", payload.Role
			case "MembershipActivated":
				if status != "invited" {
					return ErrInvalidEvent
				}
				status = "active"
			case "MembershipRoleChanged":
				if status != "active" {
					return ErrInvalidEvent
				}
				role = payload.Role
			case "MembershipRevoked":
				if status != "active" {
					return ErrInvalidEvent
				}
				status = "revoked"
			default:
				return ErrUnsupportedSchema
			}
			version++
		}
		_, err = tx.Exec(ctx, "INSERT INTO es_test_gen_view(org_id,aggregate_type,aggregate_id,generation,status,role,last_version) "+
			"VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(org_id,aggregate_type,aggregate_id,generation) "+
			"DO UPDATE SET status=EXCLUDED.status,role=EXCLUDED.role,last_version=EXCLUDED.last_version",
			key.OrganizationID, key.AggregateType, key.AggregateID, generation, status, role, version)
		return err
	}
	return p
}

func fixtureActive(t *testing.T, pool *pgxpool.Pool, scope ProjectionScope) (int, error) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	return (ProjectionGenerationStore{}).ActiveWithinTx(ctx, tx, scope)
}

func fixtureActivate(t *testing.T, pool *pgxpool.Pool, scope ProjectionScope, expected, target int) error {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := (ProjectionGenerationStore{}).ActivateWithinTx(ctx, tx, scope, expected, target); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func TestESGO01c2_ShadowGenerationCatchupAndAtomicCutover(t *testing.T) {
	pool := poolForTest(t)
	key := fixtureKey("generation-cutover")
	scope := ProjectionScope{Projector: "membership-generation", OrganizationID: key.OrganizationID, AggregateType: key.AggregateType}
	commitFixture(t, pool, key, 0, "generation-first",
		invite("reader"),
		Event{Type: "MembershipActivated", SchemaVersion: 1, Payload: json.RawMessage("{}")},
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"teacher"}`)})

	live := fixtureGenerationProjector(1)
	if n, err := live.ProjectStreamPage(ctx, pool, key, 2); err != nil || n != 2 {
		t.Fatalf("live first page: n=%d err=%v", n, err)
	}
	if err := fixtureActivate(t, pool, scope, 0, 1); !errors.Is(err, ErrProjectionNotCaughtUp) {
		t.Fatalf("premature initial activation accepted: %v", err)
	}
	if _, err := fixtureActive(t, pool, scope); !errors.Is(err, ErrNoActiveProjection) {
		t.Fatalf("incomplete live projection became visible: %v", err)
	}
	if n, err := live.ProjectStreamPage(ctx, pool, key, 2); err != nil || n != 1 {
		t.Fatalf("live final page: n=%d err=%v", n, err)
	}
	if err := fixtureActivate(t, pool, scope, 0, 1); err != nil {
		t.Fatal(err)
	}
	if active, err := fixtureActive(t, pool, scope); err != nil || active != 1 {
		t.Fatalf("initial active generation=%d err=%v", active, err)
	}

	// A new committed event is visible to source history while generation 1
	// stays readable. Generation 2 must replay all four events independently.
	commitFixture(t, pool, key, 3, "generation-later",
		Event{Type: "MembershipRoleChanged", SchemaVersion: 1, Payload: json.RawMessage(`{"role":"admin"}`)})
	shadow := fixtureGenerationProjector(2)
	if n, err := shadow.ProjectStreamPage(ctx, pool, key, 2); err != nil || n != 2 {
		t.Fatalf("shadow first page: n=%d err=%v", n, err)
	}
	if err := fixtureActivate(t, pool, scope, 1, 2); !errors.Is(err, ErrProjectionNotCaughtUp) {
		t.Fatalf("incomplete shadow accepted: %v", err)
	}
	if n, err := shadow.ProjectStreamPage(ctx, pool, key, 2); err != nil || n != 2 {
		t.Fatalf("shadow final page: n=%d err=%v", n, err)
	}

	// Switching inside a transaction is not visible until physical COMMIT.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := (ProjectionGenerationStore{}).ActivateWithinTx(ctx, tx, scope, 1, 2); err != nil {
		t.Fatal(err)
	}
	if active, err := fixtureActive(t, pool, scope); err != nil || active != 1 {
		t.Fatalf("uncommitted cutover leaked: active=%d err=%v", active, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if active, err := fixtureActive(t, pool, scope); err != nil || active != 1 {
		t.Fatalf("rolled back cutover survived: active=%d err=%v", active, err)
	}
	if err := fixtureActivate(t, pool, scope, 1, 2); err != nil {
		t.Fatal(err)
	}
	if active, err := fixtureActive(t, pool, scope); err != nil || active != 2 {
		t.Fatalf("committed cutover missing: active=%d err=%v", active, err)
	}
	if err := fixtureActivate(t, pool, scope, 1, 2); !errors.Is(err, ErrProjectionSwitchConflict) {
		t.Fatalf("stale expected-generation switch accepted: %v", err)
	}

	// Old rows survive to allow domain-managed rollback; generation 2 serves
	// the new role after a single in-transaction pointer/read-model resolution.
	readTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer readTx.Rollback(ctx)
	gen, err := (ProjectionGenerationStore{}).ActiveWithinTx(ctx, readTx, scope)
	if err != nil || gen != 2 {
		t.Fatalf("read transaction active=%d err=%v", gen, err)
	}
	var status, role string
	var version int64
	if err := readTx.QueryRow(ctx, "SELECT status,role,last_version FROM es_test_gen_view "+
		"WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND generation=$4",
		key.OrganizationID, key.AggregateType, key.AggregateID, gen).Scan(&status, &role, &version); err != nil {
		t.Fatal(err)
	}
	if status != "active" || role != "admin" || version != 4 {
		t.Fatalf("wrong active read-model state: status=%q role=%q version=%d", status, role, version)
	}
	var oldRole string
	if err := readTx.QueryRow(ctx, "SELECT role FROM es_test_gen_view "+
		"WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND generation=1",
		key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&oldRole); err != nil {
		t.Fatal(err)
	}
	if oldRole != "teacher" {
		t.Fatalf("shadow overwrote live read model: old role=%q", oldRole)
	}
	_, events, outbox, _ := state(t, pool, key)
	if events != 4 || outbox != 4 {
		t.Fatalf("rebuild wrote source/outbox: events=%d outbox=%d", events, outbox)
	}
	foreignScope := scope
	foreignScope.OrganizationID = "org_B"
	if _, err := fixtureActive(t, pool, foreignScope); !errors.Is(err, ErrNoActiveProjection) {
		t.Fatalf("cross-tenant active generation leaked: %v", err)
	}
}

func TestESGO01c2_RequiresAllStreamsCaughtUp(t *testing.T) {
	pool := poolForTest(t)
	keyA := fixtureKey("generation-stream-a")
	keyB := fixtureKey("generation-stream-b")
	commitFixture(t, pool, keyA, 0, "generation-a", invite("reader"))
	commitFixture(t, pool, keyB, 0, "generation-b", invite("teacher"))
	shadow := fixtureGenerationProjector(3)
	scope := ProjectionScope{Projector: shadow.Name, OrganizationID: keyA.OrganizationID, AggregateType: keyA.AggregateType}
	if n, err := shadow.ProjectStreamPage(ctx, pool, keyA, 1); n != 1 || err != nil {
		t.Fatalf("first stream: %d %v", n, err)
	}
	if err := fixtureActivate(t, pool, scope, 0, 3); !errors.Is(err, ErrProjectionNotCaughtUp) {
		t.Fatalf("missing second stream checkpoint accepted: %v", err)
	}
	if n, err := shadow.ProjectStreamPage(ctx, pool, keyB, 1); n != 1 || err != nil {
		t.Fatalf("second stream: %d %v", n, err)
	}
	if err := fixtureActivate(t, pool, scope, 0, 3); err != nil {
		t.Fatal(err)
	}
	if active, err := fixtureActive(t, pool, scope); active != 3 || err != nil {
		t.Fatalf("multi-stream cutover failed: active=%d err=%v", active, err)
	}
}

func TestESGO01c2_RejectInvalidProjectionGenerationRequests(t *testing.T) {
	scope := ProjectionScope{Projector: "p", OrganizationID: "org_A", AggregateType: "OrganizationMembership"}
	if _, err := (ProjectionGenerationStore{}).ActiveWithinTx(ctx, nil, scope); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("nil transaction reader accepted: %v", err)
	}
	for _, values := range [][2]int{{0, 0}, {-1, 1}, {1, 1}, {1, -1}} {
		if err := (ProjectionGenerationStore{}).ActivateWithinTx(ctx, nil, scope, values[0], values[1]); !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("nil tx or invalid generation accepted: %v", err)
		}
	}
}
