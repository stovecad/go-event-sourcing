package pgtest_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
	"github.com/stovecad/go-event-sourcing/estest/pgtest"
)

func TestBC02ConcurrentReceiptRecovery(t *testing.T) {
	for _, scenario := range []string{"duplicate-loser", "fence-confirmed-commit", "fence-definitive-rollback"} {
		t.Run(scenario, func(t *testing.T) {
			p := pgtest.Open(t)
			c := contextFor(t)
			s := storeFor(t)
			reader := readConn(t, c, p)
			schema := bc01Schema(t, c, p)
			first := bc01Begin(t, c, p)
			defer first.Rollback(c)
			root := bc02Root(t, s)
			events := bc02Events(t, "one")
			if err := root.Record(events[0]); err != nil {
				t.Fatal(err)
			}
			firstCalls := 0
			_, tentative, err := es.AppendAggregatePendingWithIntegrationWithinTx(c, first, s, root, bc02Meta("concurrent"), bc02Map("original", &firstCalls))
			if err != nil || len(tentative) != 1 || firstCalls != 1 || bc02Receipt(c, first, s, "concurrent", 0) != nil {
				t.Fatal("first tentative command")
			}
			bc02CheckCounts(t, c, reader, 0, 0, 0)
			type result struct {
				messages []es.IntegrationEnvelope
				calls    int
				err      error
			}
			done := make(chan result, 1)
			go func() {
				var res result
				res.err = func() error {
					tx, err := p.Begin(c)
					if err != nil {
						return err
					}
					defer tx.Rollback(c)
					if _, err := bc02Recover(c, tx, "concurrent", "actor", "concurrent", 0); !errors.Is(err, pgx.ErrNoRows) {
						return errors.New("original receipt unexpectedly visible")
					}
					changed := es.IntegrationMapping{ProducerContext: "changed", Map: func(es.EventEnvelope) ([]es.IntegrationEvent, error) {
						res.calls++
						return []es.IntegrationEvent{{Type: "changed", SchemaVersion: 2, Payload: json.RawMessage(`{"changed":true}`)}}, nil
					}}
					if scenario == "duplicate-loser" {
						domain, messages, err := s.AppendWithIntegrationWithinTx(c, tx, key, 0, bc02Meta("concurrent"), events, changed)
						if !errors.Is(err, es.ErrVersionConflict) || domain != nil || messages != nil || res.calls != 0 {
							return errors.New("concurrent duplicate did not lose CAS")
						}
						if err := tx.Rollback(c); err != nil {
							return err
						}
					} else {
						// Caller-owned command fence: absence before this
						// serialization point is not proof of rollback.
						if _, err := tx.Exec(c, "INSERT INTO es_stream_heads(org_id,aggregate_type,aggregate_id,head_version) VALUES($1,$2,$3,0) ON CONFLICT DO NOTHING", key.OrganizationID, key.AggregateType, key.AggregateID); err != nil {
							return err
						}
						var head int64
						if err := tx.QueryRow(c, "SELECT head_version FROM es_stream_heads WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 FOR UPDATE", key.OrganizationID, key.AggregateType, key.AggregateID).Scan(&head); err != nil {
							return err
						}
						got, err := bc02Recover(c, tx, "concurrent", "actor", "concurrent", 0)
						if scenario == "fence-definitive-rollback" {
							if !errors.Is(err, pgx.ErrNoRows) || head != 0 {
								return errors.New("receipt/head after definitive rollback")
							}
							// Only now may the same command be retried.
							_, res.messages, err = s.AppendWithIntegrationWithinTx(c, tx, key, 0, bc02Meta("concurrent"), events, changed)
							if err != nil {
								return err
							}
							if err := bc02Receipt(c, tx, s, "concurrent", 0); err != nil {
								return err
							}
							return tx.Commit(c)
						}
						if err != nil || head != 1 || !reflect.DeepEqual(got, tentative) {
							return errors.New("receipt recheck did not resolve committed original")
						}
						if err := tx.Rollback(c); err != nil {
							return err
						}
					}
					// After losing or resolving the original command,
					// recover from a fresh transaction, never remap.
					read, err := p.BeginTx(c, pgx.TxOptions{AccessMode: pgx.ReadOnly})
					if err != nil {
						return err
					}
					defer read.Rollback(c)
					res.messages, err = bc02Recover(c, read, "concurrent", "actor", "concurrent", 0)
					if err != nil {
						return err
					}
					return read.Commit(c)
				}()
				done <- res
			}()
			joined := false
			defer func() {
				if !joined {
					_ = first.Rollback(c)
					<-done
				}
			}()
			blocked := false
			for !blocked && c.Err() == nil {
				if err := reader.QueryRow(c, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=$1 AND cardinality(pg_blocking_pids(pid))>0)", schema).Scan(&blocked); err != nil {
					break
				}
				select {
				case res := <-done:
					joined = true
					t.Fatalf("contender completed before original resolution: %v", res.err)
				default:
				}
			}
			if !blocked {
				t.Fatal("actual concurrent lock not observed")
			}
			if scenario == "fence-definitive-rollback" {
				if first.Rollback(c) != nil || root.DiscardPending() != nil {
					t.Fatal("definitive rollback")
				}
			} else {
				// Actual physical COMMIT followed by synthetic loss of
				// acknowledgment, not a simulated SQL commit/network fault.
				commitThenLoseACK := func() error {
					if err := first.Commit(c); err != nil {
						return err
					}
					return errBC02LostACK
				}
				if err := commitThenLoseACK(); !errors.Is(err, errBC02LostACK) || root.Version() != 0 || len(root.PendingEvents()) != 1 {
					t.Fatal("lost ACK control")
				}
			}
			root = nil // discard original pending root; never guess ACK
			res := <-done
			joined = true
			if res.err != nil || len(res.messages) != 1 {
				t.Fatalf("contender result: %v", res.err)
			}
			if scenario == "fence-definitive-rollback" {
				if res.calls != 1 || res.messages[0].ProducerContext != "changed" || res.messages[0].SourceEventID == tentative[0].SourceEventID {
					t.Fatal("definitive rollback retry identity")
				}
			} else if res.calls != 0 || !reflect.DeepEqual(res.messages, tentative) {
				t.Fatal("committed duplicate remapped")
			}
			bc02CheckCounts(t, c, reader, 1, 1, 1)
			verify := bc01Begin(t, c, p)
			defer verify.Rollback(c)
			durable, err := bc02Recover(c, verify, "concurrent", "actor", "concurrent", 0)
			history, historyErr := s.LoadStreamWithinTx(c, verify, key, 0)
			fresh := bc02Root(t, s)
			if err != nil || !reflect.DeepEqual(durable, res.messages) || historyErr != nil || fresh.Rehydrate(history) != nil || fresh.Version() != 1 || len(fresh.PendingEvents()) != 0 || verify.Commit(c) != nil {
				t.Fatal("authorized durable recovery and fresh root")
			}
			t.Log("BC02_CONCURRENT_FENCE_RECEIPT_RECOVERY PASS", scenario)
		})
	}
}

var errBC02LostACK = errors.New("synthetic lost commit acknowledgment")
var errBC02Nonempty = errors.New("refuse populated integration table")

// Fixture-only reverse DDL rehearsal. Production rollback retains messages.
func bc02DropEmpty(c context.Context, p *pgxpool.Pool) error {
	tx, err := p.Begin(c)
	if err != nil {
		return err
	}
	defer tx.Rollback(c)
	if _, err := tx.Exec(c, "LOCK TABLE es_integration_events IN ACCESS EXCLUSIVE MODE"); err != nil {
		return err
	}
	var n int
	if err := tx.QueryRow(c, "SELECT count(*) FROM es_integration_events").Scan(&n); err != nil {
		return err
	}
	if n != 0 {
		return errBC02Nonempty
	}
	if _, err := tx.Exec(c, "DROP TABLE es_integration_events RESTRICT"); err != nil {
		return err
	}
	return tx.Commit(c)
}

func TestBC02UpgradeLegacyCompatibility(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	schema := bc01Schema(t, c, p)
	migration, err := es.MigrationSQL("0008_integration_events.sql")
	if err != nil {
		t.Fatal(err)
	}
	// Restore the fixture's known table if a failure occurs while rehearsing
	// 0007. The ordinary ownership-checked teardown still owns the schema.
	t.Cleanup(func() {
		cc, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var exists bool
		if err := p.QueryRow(cc, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{schema, "es_integration_events"}.Sanitize()).Scan(&exists); err != nil {
			t.Error("fixture migration presence check")
			return
		}
		if !exists {
			if _, err := p.Exec(cc, string(migration)); err != nil {
				t.Error("fixture migration restoration")
			}
		}
	})
	reader := readConn(t, c, p)
	if err := bc02DropEmpty(c, p); err != nil {
		t.Fatal("empty reverse DDL", err)
	}
	pre := commit(t, c, p, s, key, 0, "pre", "pre")[0]
	reactor := es.Reactor{Name: "bc02-upgrade", OrganizationID: key.OrganizationID, EventTypes: []string{codec.Type}, Store: s, Handle: func(context.Context, es.EventEnvelope) error { return nil }}
	if rep, err := reactor.TickOnce(c, p); err != nil || !rep.Delivered || rep.EventID != pre.EventID {
		t.Fatal("pre-upgrade reactor")
	}
	for _, value := range []string{"zero", "one"} {
		tx := bc01Begin(t, c, p)
		defer tx.Rollback(c)
		calls := 0
		domain, mapped, err := s.AppendWithIntegrationWithinTx(c, tx, key, 1, bc02Meta("missing-"+value), bc02Events(t, value), bc02Map("context", &calls))
		if !bc01SQLState(err, "42P01") || calls != 0 || domain != nil || mapped != nil || tx.Rollback(c) != nil {
			t.Fatalf("missing migration %s: %v", value, err)
		}
	}
	if count(t, c, reader, "SELECT count(*) FROM es_stored_events") != 1 || count(t, c, reader, "SELECT count(*) FROM es_outbox") != 1 || count(t, c, reader, "SELECT count(*) FROM es_receipts") != 1 {
		t.Fatal("missing migration mutated old tables")
	}
	var before string
	if err := reader.QueryRow(c, "SELECT row_to_json(d)::text FROM es_reactor_deliveries d WHERE reactor='bc02-upgrade' AND event_id=$1", pre.EventID).Scan(&before); err != nil {
		t.Fatal(err)
	}
	migrate := bc01Begin(t, c, p)
	defer migrate.Rollback(c)
	if _, err := migrate.Exec(c, string(migration)); err != nil || migrate.Commit(c) != nil {
		t.Fatal("additive upgrade", err)
	}
	bc02CheckCounts(t, c, reader, 1, 1, 0)
	var after string
	if err := reader.QueryRow(c, "SELECT row_to_json(d)::text FROM es_reactor_deliveries d WHERE reactor='bc02-upgrade' AND event_id=$1", pre.EventID).Scan(&after); err != nil || before != after {
		t.Fatal("legacy delivery state changed")
	}
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	calls := 0
	domain, messages, err := s.AppendWithIntegrationWithinTx(c, tx, key, 1, bc02Meta("mapped-after"), bc02Events(t, "one"), bc02Map("context", &calls))
	if err != nil || len(domain) != 1 || len(messages) != 1 || bc02Receipt(c, tx, s, "mapped-after", 1) != nil || tx.Commit(c) != nil {
		t.Fatal("new mapped writer after upgrade")
	}
	bc02CheckCounts(t, c, reader, 2, 2, 1)
	if bin := os.Getenv("ES_BC02_LEGACY_BIN"); bin != "" {
		var marker string
		if err := reader.QueryRow(c, "SELECT obj_description(current_schema()::regnamespace,'pg_namespace')").Scan(&marker); err != nil {
			t.Fatal("owned fixture marker")
		}
		cmd := exec.CommandContext(c, bin, schema, marker)
		out, err := cmd.Output()
		if err != nil || string(out) != "BC02_PINNED_V030_WRITER_READER PASS\n" {
			t.Fatalf("pinned legacy consumer execution: %v", err)
		}
		t.Log(string(out))
	} else {
		if os.Getenv("ES105_REQUIRE_PG") == "1" {
			t.Fatal("required pinned legacy consumer missing; use scripts/qualify.sh")
		}
		// Optional direct local PG run still exercises legacy API. Mandatory
		// qualification requires the independently built v0.3.0 executable.
		commit(t, c, p, s, key, 2, "legacy-after", "legacy")
		t.Log("BC02_PINNED_V030_WRITER_READER NOT_RUN (optional local fixture)")
	}
	bc02CheckCounts(t, c, reader, 3, 3, 1)
	bc01History(t, c, s, p, "pre", "one", "legacy")
	for i := 0; i < 2; i++ {
		if report, err := reactor.TickOnce(c, p); err != nil || !report.Delivered {
			t.Fatal("legacy reactor after upgrade")
		}
	}
	if count(t, c, reader, "SELECT count(*) FROM es_reactor_deliveries WHERE reactor='bc02-upgrade' AND status='delivered'") != 3 {
		t.Fatal("legacy seed/claim continuity")
	}
	if err := bc02DropEmpty(c, p); !errors.Is(err, errBC02Nonempty) {
		t.Fatal("populated reverse refused", err)
	}
	fk := bc01Begin(t, c, p)
	defer fk.Rollback(c)
	// Remove this source's delivery in the tentative transaction so the
	// child relation, rather than the old delivery FK, proves RESTRICT.
	if _, err := fk.Exec(c, "DELETE FROM es_reactor_deliveries WHERE event_id=$1", domain[0].EventID); err != nil {
		t.Fatal(err)
	}
	_, err = fk.Exec(c, "DELETE FROM es_outbox WHERE event_id=$1", domain[0].EventID)
	var pe *pgconn.PgError
	if !errors.As(err, &pe) || pe.Code != "23503" || pe.ConstraintName != "es_integration_events_source_event_id_fkey" || fk.Rollback(c) != nil {
		t.Fatalf("child lineage RESTRICT: %v", err)
	}
	verify := bc01Begin(t, c, p)
	defer verify.Rollback(c)
	got, err := bc02Recover(c, verify, "mapped-after", "actor", "mapped-after", 1)
	if err != nil || !reflect.DeepEqual(got, messages) || verify.Commit(c) != nil {
		t.Fatal("retained original message")
	}
	bc02CheckCounts(t, c, reader, 3, 3, 1)
	t.Log("BC02_UPGRADE_MISSING_MIGRATION_LEGACY_RETENTION PASS")
}

func TestBC02SourceCountBoundary(t *testing.T) {
	p := pgtest.Open(t)
	c := contextFor(t)
	s := storeFor(t)
	r := readConn(t, c, p)
	calls := 0
	mapping := bc02Map("context", &calls)
	tx := bc01Begin(t, c, p)
	defer tx.Rollback(c)
	e := bc02Events(t, "zero")[0]
	events := make([]es.Event, 257)
	for i := range events {
		events[i] = e
	}
	if domain, mapped, err := s.AppendWithIntegrationWithinTx(c, tx, key, 0, bc02Meta("too-many"), events, mapping); domain != nil || mapped != nil || !errors.Is(err, es.ErrInvalidEvent) || calls != 0 || tx.Rollback(c) != nil {
		t.Fatal("source count overflow")
	}
	tx = bc01Begin(t, c, p)
	defer tx.Rollback(c)
	domain, mapped, err := s.AppendWithIntegrationWithinTx(c, tx, key, 0, bc02Meta("max"), events[:256], mapping)
	if err != nil || len(domain) != 256 || len(mapped) != 0 || calls != 256 || tx.Rollback(c) != nil {
		t.Fatal("source count boundary")
	}
	bc02CheckCounts(t, c, r, 0, 0, 0)
	zero := bc01Begin(t, c, p)
	defer zero.Rollback(c)
	domain, mapped, err = s.AppendWithIntegrationWithinTx(c, zero, key, 0, bc02Meta("zero-output"), events[:1], mapping)
	if err != nil || len(domain) != 1 || len(mapped) != 0 || bc02Receipt(c, zero, s, "zero-output", 0) != nil || zero.Commit(c) != nil {
		t.Fatal("valid zero-output command commit")
	}
	bc02CheckCounts(t, c, r, 1, 1, 0)
	read := bc01Begin(t, c, p)
	defer read.Rollback(c)
	mapped, err = bc02Recover(c, read, "zero-output", "actor", "zero-output", 0)
	if err != nil || len(mapped) != 0 || read.Commit(c) != nil {
		t.Fatal("zero-output receipt recovery")
	}
	t.Log("BC02_SOURCE_COUNT_BOUNDARY PASS")
}
