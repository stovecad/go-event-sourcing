package eventsourcing

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

const (
	maxIntegrationSourceEvents = 256
	maxIntegrationPerSource    = 64
	maxIntegrationMessages     = 256
	maxIntegrationPayloadBytes = 64 << 10
	maxIntegrationTotalBytes   = 1 << 20
	maxIntegrationNameBytes    = 128
)

// IntegrationEvent is an independently versioned public message, not a
// domain event or a delivery acknowledgment. Payload is exact UTF-8 JSON;
// the application's pinned integration schema owns semantic validation.
type IntegrationEvent struct {
	Type          string
	SchemaVersion int
	Payload       json.RawMessage
}

// IntegrationMapper is a trusted pure deterministic callback for a newly
// appended domain event. Return zero or more messages in stable order.
// Do not perform I/O, publish effects, mutate the root or retain a tx/pool.
// The callback must return promptly; arbitrary Go code cannot be preempted.
type IntegrationMapper func(EventEnvelope) ([]IntegrationEvent, error)

// IntegrationMapping identifies one trusted producer lineage, independent
// of physical schema names. Never derive ProducerContext from request data.
type IntegrationMapping struct {
	ProducerContext string
	Map             IntegrationMapper
}

// IntegrationEnvelope is tentative until the caller's physical COMMIT.
// The stable message identity is (ProducerContext, OrganizationID,
// SourceEventID, Ordinal), independent of payload/version and delivery
// attempts. This is not an authorization credential or a delivery token.
type IntegrationEnvelope struct {
	ProducerContext string
	OrganizationID  string
	SourceEventID   int64
	Ordinal         int
	Type            string
	SchemaVersion   int
	Payload         json.RawMessage
}

func validIntegrationName(s string) bool {
	return len(s) > 0 && len(s) <= maxIntegrationNameBytes && utf8.ValidString(s) && strings.IndexByte(s, 0) < 0
}

func mapIntegrationEvents(ctx context.Context, stored []EventEnvelope, mapping IntegrationMapping) ([]IntegrationEnvelope, error) {
	out := make([]IntegrationEnvelope, 0)
	total := 0
	for _, source := range stored {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// The original append-returned envelopes must remain suitable for
		// AcceptCommitted even if a mapper uses mutable scratch buffers.
		input := source
		input.Payload = append(json.RawMessage(nil), source.Payload...)
		mapped, err := mapping.Map(input)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err != nil {
			return nil, ErrInvalidEvent // never disclose callback error text
		}
		if len(mapped) > maxIntegrationPerSource || len(mapped) > maxIntegrationMessages-len(out) {
			return nil, ErrInvalidEvent
		}
		for ordinal, m := range mapped {
			size := len(m.Payload)
			if !validIntegrationName(m.Type) || m.SchemaVersion < 1 || m.SchemaVersion > math.MaxInt32 ||
				size == 0 || size > maxIntegrationPayloadBytes || size > maxIntegrationTotalBytes-total ||
				!utf8.Valid(m.Payload) || !json.Valid(m.Payload) {
				return nil, ErrInvalidEvent
			}
			total += size
			out = append(out, IntegrationEnvelope{
				ProducerContext: mapping.ProducerContext,
				OrganizationID:  source.Key.OrganizationID,
				SourceEventID:   source.EventID,
				Ordinal:         ordinal,
				Type:            m.Type,
				SchemaVersion:   m.SchemaVersion,
				Payload:         append(json.RawMessage(nil), m.Payload...),
			})
		}
	}
	return out, nil
}

func insertIntegrationEventsWithinTx(ctx context.Context, tx pgx.Tx, producerContext string, messages []IntegrationEnvelope) error {
	if len(messages) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	sourceIDs := make([]int64, len(messages))
	ordinals := make([]int32, len(messages))
	eventTypes := make([]string, len(messages))
	schemaVersions := make([]int32, len(messages))
	payloads := make([][]byte, len(messages))
	for i, message := range messages {
		sourceIDs[i] = message.SourceEventID
		ordinals[i] = int32(message.Ordinal)
		eventTypes[i] = message.Type
		schemaVersions[i] = int32(message.SchemaVersion)
		payloads[i] = message.Payload
	}
	tag, err := tx.Exec(ctx, `INSERT INTO es_integration_events(source_event_id,integration_ordinal,producer_context,event_type,event_schema_version,payload)
SELECT source_event_id,integration_ordinal,$1,event_type,event_schema_version,payload
FROM unnest($2::bigint[],$3::integer[],$4::text[],$5::integer[],$6::bytea[])
  WITH ORDINALITY AS batch(source_event_id,integration_ordinal,event_type,event_schema_version,payload,position)
ORDER BY position`, producerContext, sourceIDs, ordinals, eventTypes, schemaVersions, payloads)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(len(messages)) {
		return ErrEventGap
	}
	return nil
}

// AppendWithIntegrationWithinTx delegates the domain CAS, immutable events
// and original outbox writes to AppendWithinTx exactly once. Migration 0008
// is required even for a zero-output mapper. The caller must authorize,
// resolve duplicate receipts, insert its receipt/authority mutations, and
// commit in THIS transaction. On ANY error (including a Go-only mapper
// failure on a healthy transaction) the caller MUST roll back the entire
// transaction. No success envelopes are returned on error. No transport,
// receipt lookup, internal transaction or replay publication is provided.
//
// The new opt-in call bounds source count, mapped output count and JSON
// output bytes, not existing domain payload bytes or mapper CPU/heap.
func (s Store) AppendWithIntegrationWithinTx(ctx context.Context, tx pgx.Tx, key AggregateKey, expected ExpectedVersion, meta EventMetadata, events []Event, mapping IntegrationMapping) ([]EventEnvelope, []IntegrationEnvelope, error) {
	if tx == nil || len(events) == 0 || len(events) > maxIntegrationSourceEvents ||
		mapping.Map == nil || !validIntegrationName(mapping.ProducerContext) {
		return nil, nil, ErrInvalidEvent
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	// Resolve the actual relation and columns even when nothing maps.
	// This is not migration checksum validation or schema authorization.
	if _, err := tx.Exec(ctx, "SELECT source_event_id,integration_ordinal,producer_context,event_type,event_schema_version,payload FROM es_integration_events LIMIT 0"); err != nil {
		return nil, nil, err
	}
	stored, err := s.AppendWithinTx(ctx, tx, key, expected, meta, events)
	if err != nil {
		return nil, nil, err
	}
	messages, err := mapIntegrationEvents(ctx, stored, mapping)
	if err != nil {
		return nil, nil, err
	}
	if err := insertIntegrationEventsWithinTx(ctx, tx, mapping.ProducerContext, messages); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return stored, messages, nil
}

// AppendAggregatePendingWithIntegrationWithinTx is the opt-in typed bridge.
// It preserves the original root/registry checks and does not acknowledge
// pending events. AcceptCommitted only after physical commit, using the
// original domain envelopes, not reconstructed history or integration rows.
func AppendAggregatePendingWithIntegrationWithinTx[S any](ctx context.Context, tx pgx.Tx, store Store, root *AggregateRoot[S], meta EventMetadata, mapping IntegrationMapping) ([]EventEnvelope, []IntegrationEnvelope, error) {
	if tx == nil || root == nil || store.Registry == nil ||
		root.registry != store.Registry || !validOperatorKey(root.Key()) {
		return nil, nil, ErrInvalidEvent
	}
	if len(root.pending) == 0 {
		return nil, nil, ErrNoPendingEvents
	}
	if len(root.pending) > maxIntegrationSourceEvents {
		return nil, nil, ErrInvalidEvent
	}
	return store.AppendWithIntegrationWithinTx(ctx, tx, root.Key(), ExpectedVersion(root.Version()), meta, root.PendingEvents(), mapping)
}
