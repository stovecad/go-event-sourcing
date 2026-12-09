package eventsourcing

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/0001_init.sql migrations/0002_snapshots.sql migrations/0003_projection_generations.sql migrations/0004_reactors.sql migrations/0005_reactor_seed_scan.sql migrations/0006_reactor_inflight_lease_idx.sql migrations/0007_reactor_seed_pass_ceiling.sql migrations/0008_integration_events.sql migrations/0009_durable_timers.sql
var schemaFS embed.FS

const testDBName = "es105_test"
const testDBUser = "es105"

var ctx = context.Background()

func guardDisposable(ctx context.Context, p *pgxpool.Pool) error {
	if os.Getenv("ES105_DISPOSABLE_ONLY") != "1" {
		return errors.New("ES105_DISPOSABLE_ONLY=1 required")
	}
	cfg := p.Config().ConnConfig
	if cfg.Host != "localhost" && cfg.Host != "127.0.0.1" && cfg.Host != "::1" {
		return errors.New("ES105 only loopback Postgres allowed")
	}
	if cfg.Database != testDBName || cfg.User != testDBUser {
		return errors.New("ES105 requires exact test database/role")
	}
	var db, user string
	if err := p.QueryRow(ctx, `SELECT current_database(),current_user`).Scan(&db, &user); err != nil {
		return err
	}
	if db != testDBName || user != testDBUser {
		return errors.New("ES105 connected database/role differs from expected test fixture")
	}
	rows, err := p.Query(ctx, `SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname='public'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	allowed := map[string]bool{
		"es_stream_heads": true, "es_stored_events": true, "es_receipts": true,
		"es_outbox": true, "es_integration_events": true, "es_timers": true, "es_checkpoints": true, "es_test_member_view": true,
		"es_projection_active_generations": true, "es_test_gen_view": true,
		"es_reactor_deliveries": true, "es_reactor_seed_cursors": true, "es_snapshots": true,
	}
	for rows.Next() {
		var name string
		if err = rows.Scan(&name); err != nil {
			return err
		}
		if !allowed[name] {
			return errors.New("ES105 database contains an unowned table; refusing destructive fixture")
		}
	}
	return rows.Err()
}
func createTestSchema(ctx context.Context, p *pgxpool.Pool) error {
	if err := guardDisposable(ctx, p); err != nil {
		return err
	}
	migration, err := schemaFS.ReadFile("migrations/0001_init.sql")
	if err != nil {
		return err
	}
	// The CI test-only DB starts empty; real PLT migrations use separate tooling.
	for _, statement := range strings.Split(string(migration), ";") {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if _, err = p.Exec(ctx, statement); err != nil {
			return err
		}
	}
	snapshotMigration, err := schemaFS.ReadFile("migrations/0002_snapshots.sql")
	if err != nil {
		return err
	}
	if _, err = p.Exec(ctx, string(snapshotMigration)); err != nil {
		return err
	}
	_, err = p.Exec(ctx, `CREATE TABLE es_test_member_view(org_id text NOT NULL,aggregate_type text NOT NULL,aggregate_id text NOT NULL,status text NOT NULL,role text NOT NULL,last_version bigint NOT NULL,PRIMARY KEY(org_id,aggregate_type,aggregate_id))`)
	if err != nil {
		return err
	}
	generationMigration, err := schemaFS.ReadFile("migrations/0003_projection_generations.sql")
	if err != nil {
		return err
	}
	for _, statement := range strings.Split(string(generationMigration), ";") {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if _, err = p.Exec(ctx, statement); err != nil {
			return err
		}
	}
	_, err = p.Exec(ctx, `CREATE TABLE es_test_gen_view(org_id text NOT NULL,aggregate_type text NOT NULL,aggregate_id text NOT NULL,generation integer NOT NULL,status text NOT NULL,role text NOT NULL,last_version bigint NOT NULL,PRIMARY KEY(org_id,aggregate_type,aggregate_id,generation))`)
	if err != nil {
		return err
	}
	reactorMigration, err := schemaFS.ReadFile("migrations/0004_reactors.sql")
	if err != nil {
		return err
	}
	for _, statement := range strings.Split(string(reactorMigration), ";") {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if _, err = p.Exec(ctx, statement); err != nil {
			return err
		}
	}
	seedMigration, err := schemaFS.ReadFile("migrations/0005_reactor_seed_scan.sql")
	if err != nil {
		return err
	}
	for _, statement := range strings.Split(string(seedMigration), ";") {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if _, err = p.Exec(ctx, statement); err != nil {
			return err
		}
	}
	leaseMigration, err := schemaFS.ReadFile("migrations/0006_reactor_inflight_lease_idx.sql")
	if err != nil {
		return err
	}
	for _, statement := range strings.Split(string(leaseMigration), ";") {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if _, err = p.Exec(ctx, statement); err != nil {
			return err
		}
	}
	passMigration, err := schemaFS.ReadFile("migrations/0007_reactor_seed_pass_ceiling.sql")
	if err != nil {
		return err
	}
	if _, err := p.Exec(ctx, string(passMigration)); err != nil {
		return err
	}
	integrationMigration, err := schemaFS.ReadFile("migrations/0008_integration_events.sql")
	if err != nil {
		return err
	}
	if _, err := p.Exec(ctx, string(integrationMigration)); err != nil {
		return err
	}
	timerMigration, err := schemaFS.ReadFile("migrations/0009_durable_timers.sql")
	if err != nil {
		return err
	}
	_, err = p.Exec(ctx, string(timerMigration))
	return err
}
func resetTestTables(ctx context.Context, p *pgxpool.Pool) error {
	if err := guardDisposable(ctx, p); err != nil {
		return err
	}
	_, err := p.Exec(ctx, `TRUNCATE es_timers,es_integration_events,es_snapshots,es_reactor_seed_cursors,es_reactor_deliveries,es_outbox,es_test_gen_view,es_test_member_view,es_projection_active_generations,es_checkpoints,es_receipts,es_stored_events,es_stream_heads RESTART IDENTITY`)
	return err
}

// dropTestSchema deliberately relies on PostgreSQL RESTRICT and never CASCADEs.
func dropTestSchema(ctx context.Context, p *pgxpool.Pool) error {
	if err := guardDisposable(ctx, p); err != nil {
		return err
	}
	_, err := p.Exec(ctx, `DROP TABLE IF EXISTS es_timers,es_integration_events,es_snapshots,es_reactor_seed_cursors,es_reactor_deliveries,es_test_gen_view,es_projection_active_generations,es_test_member_view,es_checkpoints,es_outbox,es_receipts,es_stored_events,es_stream_heads`)
	return err
}
func poolForTest(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("PG_URL")
	if dsn == "" {
		if os.Getenv("ES105_REQUIRE_PG") == "1" {
			t.Fatal("PG_URL required")
		}
		t.Skip("real disposable PostgreSQL required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 12
	p, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	// Reject BEFORE any schema creation or truncation on unsafe connections.
	if err = guardDisposable(ctx, p); err != nil {
		t.Fatal(err)
	}
	// DDL is done once per test via a clean schema reset. These integration
	// tests must not run in parallel; each session connects to a disposable DB.
	if err = dropTestSchema(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err = createTestSchema(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err = resetTestTables(ctx, p); err != nil {
		t.Fatal(err)
	}
	return p
}
func fixtureRegistry() *Registry {
	r := NewRegistry()
	for _, n := range []string{"MembershipInvited", "MembershipActivated", "MembershipRoleChanged", "MembershipRevoked"} {
		name := n
		_ = r.Register(name, 1, func(data json.RawMessage) error {
			var obj map[string]any
			if err := json.Unmarshal(data, &obj); err != nil {
				return err
			}
			if obj == nil {
				return ErrInvalidEvent
			}
			return nil
		})
	}
	return r
}
func fixtureStore() Store { return Store{Registry: fixtureRegistry()} }
func projectMembership(ctx context.Context, tx pgx.Tx, key AggregateKey, events []EventEnvelope) error {
	var status, role string
	err := tx.QueryRow(ctx, `SELECT status,role FROM es_test_member_view WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3`, key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&status, &role)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	for _, e := range events {
		var data struct {
			Role string `json:"role"`
		}
		if err = json.Unmarshal(e.Payload, &data); err != nil {
			return err
		}
		switch e.Type {
		case "MembershipInvited":
			status = "invited"
			role = data.Role
		case "MembershipActivated":
			if status != "invited" {
				return errors.New("cannot activate uninvited member")
			}
			status = "active"
		case "MembershipRoleChanged":
			if status != "active" {
				return errors.New("cannot change role before active")
			}
			role = data.Role
		case "MembershipRevoked":
			if status == "" || status == "revoked" {
				return errors.New("cannot revoke")
			}
			status = "revoked"
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO es_test_member_view(org_id,aggregate_type,aggregate_id,status,role,last_version) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(org_id,aggregate_type,aggregate_id) DO UPDATE SET status=EXCLUDED.status,role=EXCLUDED.role,last_version=EXCLUDED.last_version`, key.OrganizationID, key.AggregateType, key.AggregateID, status, role, events[len(events)-1].StreamVersion)
	return err
}
func fixtureProjector(aggregateType string, fail bool) Projector {
	p := Projector{Name: "membership-current", Generation: 1, AggregateType: aggregateType, Store: fixtureStore(), Apply: projectMembership}
	if fail {
		p.BeforeCheckpoint = func() error { return errors.New("INJECTED_AFTER_VIEW_BEFORE_CHECKPOINT") }
	}
	return p
}
func tick(ctx context.Context, p *pgxpool.Pool, fail bool) (int, error) {
	return fixtureProjector("OrganizationMembership", fail).Tick(ctx, p)
}

type testStore struct{}

func (testStore) AppendWithinTx(ctx context.Context, tx pgx.Tx, key AggregateKey, expected int64, commitID, commandID, actorID string, events []Event) ([]EventEnvelope, error) {
	return fixtureStore().AppendWithinTx(ctx, tx, key, ExpectedVersion(expected), EventMetadata{CommitID: commitID, CommandID: commandID, ActorID: actorID}, events)
}

type testReceipt struct {
	Key                     AggregateKey
	CommandID               string
	StableActorID           string
	CanonicalDigest         string
	OriginalExpectedVersion int64
	Outcome                 string
}

func (testStore) InsertReceiptWithinTx(ctx context.Context, tx pgx.Tx, r testReceipt) error {
	return fixtureStore().InsertReceiptWithinTx(ctx, tx, Receipt{Key: r.Key, CommandID: r.CommandID, ActorID: r.StableActorID, CanonicalDigest: r.CanonicalDigest, OriginalExpectedVersion: ExpectedVersion(r.OriginalExpectedVersion), Outcome: json.RawMessage(`"` + r.Outcome + `"`)})
}
