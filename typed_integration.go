package eventsourcing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"unicode"

	"github.com/jackc/pgx/v5"
)

// ErrNoPendingEvents means a command has no new aggregate events to append.
// For a domain no-op, the PLT application may write a receipt only, in its
// OWN transaction; do not invent a domain event to record a no-op.
var ErrNoPendingEvents = errors.New("eventsourcing: aggregate has no pending events")

// TypedEventCodec is a domain-owned, version-pinned JSON codec for one
// (event type, numeric schema version). It does not choose event types from
// untrusted JSON and does not perform SQL, authorization or event dispatch.
// Validate must be deterministic and side-effect-free; returned callback
// errors are redacted. A codec cannot upgrade a stored event across versions:
// use an explicit Upcasters chain for historical schema evolution.
type TypedEventCodec[T any] struct {
	Type          string
	SchemaVersion int
	Validate      func(T) error
}

type typedJSONKeyScan struct {
	foldedAlias  bool
	negativeZero bool
}

func (c TypedEventCodec[T]) valid() bool {
	return c.Type != "" && c.SchemaVersion >= 1 && c.Validate != nil
}

// Signature is a stable handler-map key for AggregatePartial. It is distinct
// from an aggregate stream version or an EventEnvelope.EventID.
func (c TypedEventCodec[T]) Signature() EventSignature {
	return EventSignature{Type: c.Type, SchemaVersion: c.SchemaVersion}
}

// DecodePayload strictly decodes this pinned event schema. Unknown or duplicate
// JSON object fields, trailing JSON values and JSON null are not accepted.
// Domain validation runs on the independently decoded value. No raw
// decoder/validator/serializer error containing user data escapes.
func (c TypedEventCodec[T]) DecodePayload(payload json.RawMessage) (T, error) {
	return c.decodePayload(payload, nil)
}

func (c TypedEventCodec[T]) decodePayload(payload json.RawMessage, scan *typedJSONKeyScan) (T, error) {
	var zero T
	if !c.valid() {
		return zero, ErrUnsupportedSchema
	}
	if !json.Valid(payload) || bytes.Equal(bytes.TrimSpace(payload), []byte("null")) {
		return zero, ErrInvalidEvent
	}
	// Every JSON object member needs a colon. Valid JSON with fewer than
	// two colon bytes cannot contain duplicate keys, even when some colons
	// occur inside strings.
	firstColon := bytes.IndexByte(payload, ':')
	if firstColon >= 0 && bytes.IndexByte(payload[firstColon+1:], ':') >= 0 && bytes.IndexByte(payload, '{') >= 0 {
		if !typedJSONKeysUnique(payload, scan) {
			return zero, ErrInvalidEvent
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var value T
	if err := decoder.Decode(&value); err != nil {
		return zero, ErrInvalidEvent
	}
	if err := c.Validate(value); err != nil {
		return zero, ErrInvalidEvent
	}
	return value, nil
}

func typedJSONKeysUnique(payload []byte, scan *typedJSONKeyScan) bool {
	if scan == nil {
		switch checkUnescapedJSONKeys(payload) {
		case jsonKeysUnique:
			return true
		case jsonKeysDuplicate:
			return false
		}
	}
	keys := json.NewDecoder(bytes.NewReader(payload))
	keys.UseNumber()
	return hasUniqueJSONKeys(keys, scan)
}

// A Go decoder can merge duplicate members that PostgreSQL JSONB replaces.
// Walk the validated input before decoding so neither version is staged.
func hasUniqueJSONKeys(decoder *json.Decoder, scan *typedJSONKeyScan) bool {
	token, err := decoder.Token()
	if err != nil {
		return false
	}
	if scan != nil && !scan.negativeZero {
		if number, ok := token.(json.Number); ok && number[0] == '-' {
			// Include values that round to signed zero in a float32 field.
			value, _ := strconv.ParseFloat(string(number), 32)
			scan.negativeZero = value == 0
		}
	}
	switch token {
	case json.Delim('{'):
		seen := make(map[string]struct{})
		for decoder.More() {
			token, err := decoder.Token()
			key, ok := token.(string)
			if err != nil || !ok {
				return false
			}
			if _, duplicate := seen[key]; duplicate {
				return false
			}
			seen[key] = struct{}{}
			if !hasUniqueJSONKeys(decoder, scan) {
				return false
			}
		}
		if scan != nil && !scan.foldedAlias && len(seen) > 1 {
			scan.foldedAlias = hasFoldedJSONKeys(seen)
		}
	case json.Delim('['):
		for decoder.More() {
			if !hasUniqueJSONKeys(decoder, scan) {
				return false
			}
		}
	default:
		return true
	}
	_, err = decoder.Token()
	return err == nil
}

// Fold only for collision detection. The original keys still go intact to
// encoding/json, whose struct selection and map behavior remain authoritative.
func hasFoldedJSONKeys(keys map[string]struct{}) bool {
	var aliases map[string]struct{}
	for key := range keys {
		folded := strings.Map(foldJSONKeyRune, key)
		if folded == key {
			continue
		}
		if _, same := keys[folded]; same {
			return true
		}
		if _, same := aliases[folded]; same {
			return true
		}
		if aliases == nil {
			aliases = make(map[string]struct{})
		}
		aliases[folded] = struct{}{}
	}
	return false
}

func foldJSONKeyRune(r rune) rune {
	if r >= unicode.MaxASCII {
		for {
			next := unicode.SimpleFold(r)
			if next <= r {
				r = next
				break
			}
			r = next
		}
	}
	if r >= 'A' && r <= 'Z' {
		return r + ('a' - 'A')
	}
	return r
}

// Register installs the codec's exact type/version in the existing Registry.
// Duplicate registration and invalid configuration fail closed. The codec
// must be registered BEFORE the first append or replay using that version.
// Appends with distinct case-folding aliases must decode to the same value
// after JSONB normalization. Historical reads retain the original decoder.
func (c TypedEventCodec[T]) Register(registry *Registry) error {
	if registry == nil || !c.valid() {
		return ErrUnsupportedSchema
	}
	return registry.register(c.Type, c.SchemaVersion, eventValidation{
		read: func(payload json.RawMessage) error {
			_, err := c.DecodePayload(payload)
			return err
		},
		prepareAppend: c.prepareAppend,
	})
}

func (c TypedEventCodec[T]) prepareAppend(payload json.RawMessage) (jsonbParityCheck, error) {
	var scan typedJSONKeyScan
	original, err := c.decodePayload(payload, &scan)
	if err != nil || !scan.foldedAlias {
		return nil, err
	}
	return func(normalized json.RawMessage) error {
		durable, err := c.DecodePayload(normalized)
		// DeepEqual considers signed zeros equal, although a reducer can
		// distinguish their signs. Fail closed on that numeric ambiguity.
		if err != nil || scan.negativeZero || !reflect.DeepEqual(original, durable) {
			return ErrInvalidEvent
		}
		return nil
	}, nil
}

// Have PostgreSQL normalize the exact input on the caller's connection. This
// needs no table grants and bounds the returned text by the normal append cap.
func validateTypedAppendJSONB(ctx context.Context, tx pgx.Tx, payload json.RawMessage, check jsonbParityCheck) error {
	const query = `WITH normalized AS MATERIALIZED (
 SELECT ($1::text::jsonb)::text AS payload
) SELECT CASE WHEN octet_length(payload) <= $2::bigint THEN payload END FROM normalized`
	var normalized []byte
	if err := tx.QueryRow(ctx, query, string(payload), MaxEventPageEventBytes).Scan(&normalized); err != nil {
		return err
	}
	if normalized == nil {
		return ErrReplayBudgetExceeded
	}
	return check(normalized)
}

// Encode creates a validated Event from a typed domain-owned value.
// Round-tripping through the strict decoder makes a custom JSON Marshaler
// subject to the same schema and domain validator as persisted history.
// Returned JSON bytes do not alias caller-provided event payload buffers.
func (c TypedEventCodec[T]) Encode(value T) (Event, error) {
	if !c.valid() {
		return Event{}, ErrUnsupportedSchema
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return Event{}, ErrInvalidEvent
	}
	if _, err := c.DecodePayload(payload); err != nil {
		return Event{}, err
	}
	return Event{Type: c.Type, SchemaVersion: c.SchemaVersion,
		Payload: append(json.RawMessage(nil), payload...)}, nil
}

// Decode accepts only this codec's EXACT event type and schema version.
// A v1 event is never silently decoded as v2; use Upcasters before decoding.
func (c TypedEventCodec[T]) Decode(event Event) (T, error) {
	var zero T
	if !c.valid() || event.Type != c.Type || event.SchemaVersion != c.SchemaVersion {
		return zero, ErrUnsupportedSchema
	}
	return c.DecodePayload(event.Payload)
}

// DecodeEnvelope decodes the stored/upcast event body but does not treat
// EventEnvelope actor, tenant or command fields as an authorization grant.
func (c TypedEventCodec[T]) DecodeEnvelope(envelope EventEnvelope) (T, error) {
	return c.Decode(Event{Type: envelope.Type, SchemaVersion: envelope.SchemaVersion,
		Payload: envelope.Payload})
}

// TypedAggregateReducer adapts a typed, pure domain handler to the existing
// AggregatePartial handler signature. Decode/handler failures abort the staged
// aggregate transition; domain error strings are never exposed.
func TypedAggregateReducer[S any, T any](
	codec TypedEventCodec[T], apply func(*S, T) error,
) (AggregateReducer[S], error) {
	if !codec.valid() || apply == nil {
		return nil, ErrInvalidEvent
	}
	return func(state *S, payload json.RawMessage) error {
		decoded, err := codec.DecodePayload(payload)
		if err != nil {
			return err
		}
		if err := apply(state, decoded); err != nil {
			return ErrInvalidEvent
		}
		return nil
	}, nil
}

// AppendAggregatePendingWithinTx bridges a non-concurrent AggregateRoot to
// the canonical Store.AppendWithinTx CAS/outbox implementation. The root's
// exact registry pointer must match Store.Registry. A zero-event command
// returns ErrNoPendingEvents; PLT may separately insert a no-op receipt.
//
// The caller must FIRST resolve trusted tenant, actor and current grants
// and hold the required authorization fence in THIS SAME pgx.Tx. This helper
// neither issues authorization checks nor inserts receipts. It does NOT
// commit, roll back or call root.AcceptCommitted. On success the caller
// inserts its domain authority changes and idempotency receipt in the same
// transaction, then calls tx.Commit. ONLY after successful COMMIT should it
// call root.AcceptCommitted(returned envelopes). On a failed transaction
// call root.DiscardPending. Never call AcceptCommitted before SQL COMMIT.
func AppendAggregatePendingWithinTx[S any](
	ctx context.Context, tx pgx.Tx, store Store,
	root *AggregateRoot[S], meta EventMetadata,
) ([]EventEnvelope, error) {
	if tx == nil || root == nil || store.Registry == nil ||
		root.registry != store.Registry || !validOperatorKey(root.Key()) {
		return nil, ErrInvalidEvent
	}
	pending := root.PendingEvents()
	if len(pending) == 0 {
		return nil, ErrNoPendingEvents
	}
	return store.AppendWithinTx(ctx, tx, root.Key(), ExpectedVersion(root.Version()), meta, pending)
}
