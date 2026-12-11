package eventsourcing

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type integrationCountingTx struct {
	pgx.Tx
	preflights int
	inserts    int
}

func (tx *integrationCountingTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	statement := strings.Join(strings.Fields(strings.ToUpper(sql)), " ")
	switch {
	case strings.Contains(statement, "INSERT INTO ES_INTEGRATION_EVENTS"):
		tx.inserts++
	case strings.Contains(statement, "FROM ES_INTEGRATION_EVENTS LIMIT 0"):
		tx.preflights++
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

func TestIntegrationAppendBatchesMessagesAndPreservesBytes(t *testing.T) {
	for _, tc := range []struct {
		name              string
		messagesPerSource int
		inserts           int
	}{
		{name: "no output", messagesPerSource: 0, inserts: 0},
		{name: "256 messages", messagesPerSource: 64, inserts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := poolForTest(t)
			const producer = "membership-public"
			key := fixtureKey("integration-batch")
			meta := EventMetadata{CommitID: "integration-batch-commit", CommandID: "membership-invite", ActorID: "admin_A"}
			events := []Event{invite("reader"), invite("reviewer"), invite("author"), invite("owner")}
			message := func(version int64, ordinal int) IntegrationEvent {
				return IntegrationEvent{
					Type:          fmt.Sprintf("MembershipNotice%d", ordinal%3),
					SchemaVersion: int(version) + ordinal%3,
					Payload:       fmt.Appendf(nil, " { \"ordinal\" : %d, \"source\" : %d, \"text\" : \"café\\u0000\", \"ordinal\": -1 }\n", ordinal, version),
				}
			}
			calls := 0
			mapping := IntegrationMapping{ProducerContext: producer, Map: func(source EventEnvelope) ([]IntegrationEvent, error) {
				calls++
				messages := make([]IntegrationEvent, tc.messagesPerSource)
				for ordinal := range messages {
					messages[ordinal] = message(source.StreamVersion, ordinal)
				}
				return messages, nil
			}}

			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			counted := &integrationCountingTx{Tx: tx}
			stored, messages, err := fixtureStore().AppendWithIntegrationWithinTx(ctx, counted, key, 0, meta, events, mapping)
			if err != nil {
				t.Fatal(err)
			}
			if counted.preflights != 1 || counted.inserts != tc.inserts {
				t.Fatalf("preflights=%d inserts=%d, want 1 and %d", counted.preflights, counted.inserts, tc.inserts)
			}
			if calls != len(events) || len(stored) != len(events) || len(messages) != len(events)*tc.messagesPerSource {
				t.Fatalf("mapper calls=%d events=%d messages=%d, want %d, %d, %d", calls, len(stored), len(messages), len(events), len(events), len(events)*tc.messagesPerSource)
			}
			for i, source := range stored {
				for ordinal := 0; ordinal < tc.messagesPerSource; ordinal++ {
					mapped := message(source.StreamVersion, ordinal)
					want := IntegrationEnvelope{
						ProducerContext: producer,
						OrganizationID:  key.OrganizationID,
						SourceEventID:   source.EventID,
						Ordinal:         ordinal,
						Type:            mapped.Type,
						SchemaVersion:   mapped.SchemaVersion,
						Payload:         mapped.Payload,
					}
					index := i*tc.messagesPerSource + ordinal
					if got := messages[index]; !reflect.DeepEqual(got, want) {
						t.Fatalf("message %d: got %+v, want %+v", index, got, want)
					}
				}
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}

			rows, err := pool.Query(ctx, `SELECT i.producer_context,e.org_id,i.source_event_id,i.integration_ordinal,i.event_type,i.event_schema_version,i.payload
FROM es_integration_events i JOIN es_stored_events e ON e.event_id=i.source_event_id
WHERE e.commit_id=$1 ORDER BY e.event_ordinal,i.integration_ordinal`, meta.CommitID)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			i := 0
			for rows.Next() {
				var got IntegrationEnvelope
				var payload []byte
				if err := rows.Scan(&got.ProducerContext, &got.OrganizationID, &got.SourceEventID, &got.Ordinal, &got.Type, &got.SchemaVersion, &payload); err != nil {
					t.Fatal(err)
				}
				got.Payload = payload
				if i >= len(messages) {
					t.Fatalf("unexpected persisted message %+v", got)
				}
				if !reflect.DeepEqual(got, messages[i]) {
					t.Fatalf("persisted message %d: got %+v, want %+v", i, got, messages[i])
				}
				i++
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if i != len(messages) {
				t.Fatalf("persisted %d messages, want %d", i, len(messages))
			}
		})
	}
}
