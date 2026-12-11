package eventsourcing

import (
	"bytes"
	"encoding/json"
	"errors"
)

var (
	ErrPendingEvents  = errors.New("eventsourcing: uncommitted aggregate events")
	ErrCommitMismatch = errors.New("eventsourcing: committed batch differs from pending events")
)

// EventSignature distinguishes event name from its independently versioned schema.
// A version belongs to an event type, never to an aggregate's streamVersion.
type EventSignature struct {
	Type          string
	SchemaVersion int
}

// AggregateReducer must be deterministic and side-effect free. It modifies
// only the staged state supplied by AggregateRoot; never use it to send email,
// change PLT authorization, append events, or call an external provider.
type AggregateReducer[S any] func(*S, json.RawMessage) error

// AggregatePartial groups related event handlers within a single aggregate.
// Multiple partials may observe the same event, in registration order. Each
// handler is run against staged state; a failure aborts the entire transition.
type AggregatePartial[S any] struct {
	Name     string
	Handlers map[EventSignature]AggregateReducer[S]
}

// CloneState must return a DEEP, independent copy, including any maps, slices,
// pointers, and nested values used by reducers. Shallow copies violate the
// aggregate's atomic rollback and read-isolation guarantees.
type CloneState[S any] func(S) (S, error)

// AggregateRoot implements an in-memory, non-concurrent command aggregate.
// It has no database, actor/ACL, or COMMIT authority. Version is the last
// persisted stream version; pending events change working state but not Version.
// A caller first commits its PLT-owned pgx.Tx, THEN calls AcceptCommitted with
// the exact EventEnvelope slice returned by Store.AppendWithinTx. On a failed
// SQL transaction, call DiscardPending instead. Do not mark uncommitted data
// accepted or run domain side effects from reducers/replay.
type AggregateRoot[S any] struct {
	key       AggregateKey
	registry  *Registry
	clone     CloneState[S]
	initial   S
	committed S
	working   S
	version   int64
	pending   []Event
	partials  []AggregatePartial[S]
	frozen    bool
}

// NewAggregateRoot enforces a trusted stream key, event registry, and a
// domain-defined deep-clone policy. It never resolves tenant or actor identity.
func NewAggregateRoot[S any](key AggregateKey, initial S, clone CloneState[S], registry *Registry) (*AggregateRoot[S], error) {
	if key.OrganizationID == "" || key.AggregateType == "" || key.AggregateID == "" || clone == nil || registry == nil {
		return nil, ErrInvalidEvent
	}
	start, err := clone(initial)
	if err != nil {
		return nil, ErrInvalidEvent
	}
	committed, err := clone(start)
	if err != nil {
		return nil, ErrInvalidEvent
	}
	working, err := clone(start)
	if err != nil {
		return nil, ErrInvalidEvent
	}
	return &AggregateRoot[S]{key: key, registry: registry, clone: clone, initial: start, committed: committed, working: working}, nil
}

func (a *AggregateRoot[S]) Key() AggregateKey { return a.key }

// Version excludes pending changes; use it as the expectedVersion for append.
func (a *AggregateRoot[S]) Version() int64 { return a.version }

// State returns an independent copy so callers cannot bypass Record/handlers.
func (a *AggregateRoot[S]) State() (S, error) {
	state, err := a.clone(a.working)
	if err != nil {
		var zero S
		return zero, ErrInvalidEvent
	}
	return state, nil
}

// PendingEvents never exposes internal json.RawMessage byte storage.
func (a *AggregateRoot[S]) PendingEvents() []Event {
	result := make([]Event, len(a.pending))
	for i, ev := range a.pending {
		result[i] = cloneEvent(ev)
	}
	return result
}

func cloneEvent(ev Event) Event {
	ev.Payload = append(json.RawMessage(nil), ev.Payload...)
	return ev
}

// AddPartial must happen before recording or replaying any events. Handler
// maps are copied so later registrations by callers cannot alter routing.
func (a *AggregateRoot[S]) AddPartial(partial AggregatePartial[S]) error {
	if a.frozen || partial.Name == "" || len(partial.Handlers) == 0 {
		return ErrInvalidEvent
	}
	for _, installed := range a.partials {
		if installed.Name == partial.Name {
			return ErrInvalidEvent
		}
	}
	copyHandlers := make(map[EventSignature]AggregateReducer[S], len(partial.Handlers))
	for key, apply := range partial.Handlers {
		if key.Type == "" || key.SchemaVersion <= 0 || apply == nil {
			return ErrInvalidEvent
		}
		copyHandlers[key] = apply
	}
	a.partials = append(a.partials, AggregatePartial[S]{Name: partial.Name, Handlers: copyHandlers})
	return nil
}

func (a *AggregateRoot[S]) apply(staged *S, ev Event) error {
	if err := a.registry.Validate(ev); err != nil {
		return err
	}
	signature := EventSignature{Type: ev.Type, SchemaVersion: ev.SchemaVersion}
	matched := false
	for _, partial := range a.partials {
		reducer, ok := partial.Handlers[signature]
		if !ok {
			continue
		}
		matched = true
		// One partial must not mutate the payload observed by later partials.
		if err := reducer(staged, append(json.RawMessage(nil), ev.Payload...)); err != nil {
			return ErrInvalidEvent
		}
	}
	if !matched {
		return ErrUnsupportedSchema
	}
	return nil
}

// Record stages one validated domain event and updates working state. No
// external event, receipt, or transaction is produced by this operation.
func (a *AggregateRoot[S]) Record(ev Event) error {
	staged, err := a.clone(a.working)
	if err != nil {
		return ErrInvalidEvent
	}
	copyOfEvent := cloneEvent(ev)
	if err := a.apply(&staged, copyOfEvent); err != nil {
		return err
	}
	a.working = staged
	a.pending = append(a.pending, copyOfEvent)
	a.frozen = true
	return nil
}

// DiscardPending reverts to the last confirmed committed state after an SQL
// rollback. Version and prior committed history are never changed.
func (a *AggregateRoot[S]) DiscardPending() error {
	staged, err := a.clone(a.committed)
	if err != nil {
		return ErrInvalidEvent
	}
	a.working = staged
	a.pending = nil
	return nil
}

func compact(payload json.RawMessage) ([]byte, error) {
	var buf bytes.Buffer
	if err := json.Compact(&buf, payload); err != nil {
		return nil, ErrInvalidEvent
	}
	return buf.Bytes(), nil
}

// AcceptCommitted promotes pending state ONLY after the caller's SQL COMMIT.
// Validate the whole returned batch before changing Version or clearing
// pending; this is an application acknowledgement, not a PostgreSQL commit.
// Pass the original envelopes returned by append, not JSONB-reloaded history:
// compact-byte equality preserves key order and number spelling. After an
// uncertain COMMIT, resolve durable state and rehydrate a fresh root instead.
func (a *AggregateRoot[S]) AcceptCommitted(stored []EventEnvelope) error {
	if len(a.pending) == 0 || len(stored) != len(a.pending) {
		return ErrCommitMismatch
	}
	for i, got := range stored {
		want := a.pending[i]
		if got.Key != a.key || got.StreamVersion != a.version+int64(i)+1 || got.Type != want.Type || got.SchemaVersion != want.SchemaVersion {
			return ErrCommitMismatch
		}
		// Append returns the original payload bytes. Identical valid JSON
		// needs no compaction. Payloads with different bytes still use it.
		if bytes.Equal(want.Payload, got.Payload) {
			if !json.Valid(want.Payload) {
				return ErrCommitMismatch
			}
			continue
		}
		before, err1 := compact(want.Payload)
		after, err2 := compact(got.Payload)
		if err1 != nil || err2 != nil || !bytes.Equal(before, after) {
			return ErrCommitMismatch
		}
	}
	committed, err := a.clone(a.working)
	if err != nil {
		return ErrInvalidEvent
	}
	a.committed = committed
	a.version += int64(len(a.pending))
	a.pending = nil
	return nil
}

// Rehydrate rebuilds a complete stream from version 1 using only deterministic
// reducers. This never appends to a store or fires reactors. A failed event
// leaves the aggregate unchanged. Call DiscardPending before any history load.
func (a *AggregateRoot[S]) Rehydrate(history []EventEnvelope) error {
	if len(a.pending) != 0 {
		return ErrPendingEvents
	}
	return a.consumeHistory(a.initial, 0, history)
}

// ApplyHistory consumes the next contiguous persisted batch, for use after
// Store.LoadStreamWithinTx(..., afterVersion). It cannot skip an unknown event.
func (a *AggregateRoot[S]) ApplyHistory(history []EventEnvelope) error {
	if len(a.pending) != 0 {
		return ErrPendingEvents
	}
	return a.consumeHistory(a.committed, a.version, history)
}

func (a *AggregateRoot[S]) consumeHistory(start S, version int64, history []EventEnvelope) error {
	return a.consumeHistoryWithUpcasters(start, version, history, nil)
}

// Both replay modes validate the complete stream identity and sequence
// before invoking any domain callback. Upcast all events before reducers,
// preserving the all-or-nothing conversion contract.
func (a *AggregateRoot[S]) consumeHistoryWithUpcasters(start S, version int64, history []EventEnvelope, upcasters *Upcasters) error {
	if upcasters != nil && upcasters.registry != a.registry {
		return ErrInvalidEvent
	}
	if err := a.preflightHistory(history, version); err != nil {
		return err
	}
	if upcasters != nil {
		converted, err := upcasters.UpcastHistory(history)
		if err != nil {
			return err
		}
		history = converted
	}
	staged, err := a.clone(start)
	if err != nil {
		return ErrInvalidEvent
	}
	for _, envelope := range history {
		if err := a.apply(&staged, Event{Type: envelope.Type, SchemaVersion: envelope.SchemaVersion, Payload: envelope.Payload}); err != nil {
			return err
		}
	}
	return a.publishReplayedState(staged, version+int64(len(history)))
}

// Publish a fully staged state only after producing an independent committed
// copy. Neither a failed clone nor a failed reducer changes the live root.
func (a *AggregateRoot[S]) publishReplayedState(staged S, version int64) error {
	committed, err := a.clone(staged)
	if err != nil {
		return ErrInvalidEvent
	}
	a.committed = committed
	a.working = staged
	a.version = version
	a.pending = nil
	a.frozen = true
	return nil
}

func (a *AggregateRoot[S]) preflightHistory(history []EventEnvelope, afterVersion int64) error {
	for i, stored := range history {
		if stored.Key != a.key {
			return ErrInvalidEvent
		}
		if stored.StreamVersion != afterVersion+int64(i)+1 {
			return ErrEventGap
		}
	}
	return nil
}
