package eventsourcing

import (
	"encoding/json"
	"errors"
	"sync"
)

var (
	ErrUpcastGap    = errors.New("eventsourcing: missing event schema upcast step")
	ErrUpcastFailed = errors.New("eventsourcing: event schema upcast failed")
)

// EventUpcast transforms one persisted schema version to its immediate
// successor. It must be deterministic, side-effect free and independent of
// wall clocks, network access, SQL and caller secrets.
// The supplied payload is a private copy, never the stored event's bytes.
type EventUpcast func(json.RawMessage) (json.RawMessage, error)

// Upcasters upgrades legacy event payloads IN MEMORY for projections and
// aggregate history. The persisted event type, schema, and JSON are immutable.
// Each type has an explicitly pinned current version and only adjacent
// version steps (v1 -> v2 -> v3, never v1 -> v3 shortcuts).
// The Registry must validate both the persisted and every resulting version.
// Register and SetCurrent are concurrency safe; configure a complete chain
// before starting readers. A missing/partial chain fails closed.
type Upcasters struct {
	mu       sync.RWMutex
	registry *Registry
	current  map[string]int
	steps    map[string]map[int]EventUpcast
}

func NewUpcasters(registry *Registry) *Upcasters {
	return &Upcasters{registry: registry, current: make(map[string]int), steps: make(map[string]map[int]EventUpcast)}
}

// SetCurrent pins the target version once. To change it, deploy a new fully
// configured Upcasters instance; do not change a running replay policy.
func (u *Upcasters) SetCurrent(eventType string, currentVersion int) error {
	if u == nil || u.registry == nil || eventType == "" || currentVersion < 1 {
		return ErrUnsupportedSchema
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if _, exists := u.current[eventType]; exists {
		return ErrUnsupportedSchema
	}
	if u.current == nil {
		u.current = make(map[string]int)
	}
	u.current[eventType] = currentVersion
	return nil
}

// Register only accepts a one-version upgrade within the previously pinned
// target. Duplicate or skipping edges are rejected.
func (u *Upcasters) Register(eventType string, fromVersion, toVersion int, transform EventUpcast) error {
	if u == nil || u.registry == nil || eventType == "" || fromVersion < 1 || toVersion != fromVersion+1 || transform == nil {
		return ErrUnsupportedSchema
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	current, ok := u.current[eventType]
	if !ok || toVersion > current {
		return ErrUnsupportedSchema
	}
	if u.steps == nil {
		u.steps = make(map[string]map[int]EventUpcast)
	}
	if u.steps[eventType] == nil {
		u.steps[eventType] = make(map[int]EventUpcast)
	}
	if _, exists := u.steps[eventType][fromVersion]; exists {
		return ErrUnsupportedSchema
	}
	u.steps[eventType][fromVersion] = transform
	return nil
}

// UpcastEvent validates and deep-copies the original event and every
// intermediate payload; it never changes the event type. An unavailable
// version, broken chain, malformed JSON or failed validator is an ERROR,
// never a silent skip or fallback to a different schema. Transformer errors
// are deliberately redacted to avoid exposing domain/user data.
func (u *Upcasters) UpcastEvent(original Event) (Event, error) {
	if u == nil || u.registry == nil || original.Type == "" || original.SchemaVersion < 1 {
		return Event{}, ErrUnsupportedSchema
	}
	if err := u.registry.Validate(original); err != nil {
		return Event{}, err
	}
	u.mu.RLock()
	target, ok := u.current[original.Type]
	if !ok || original.SchemaVersion > target {
		u.mu.RUnlock()
		return Event{}, ErrUnsupportedSchema
	}
	// Do not allocate based on an arbitrarily distant configured target.
	// Only installed adjacent steps can be collected before a gap.
	steps := make([]EventUpcast, 0)
	for version := original.SchemaVersion; version < target; version++ {
		step := u.steps[original.Type][version]
		if step == nil {
			u.mu.RUnlock()
			return Event{}, ErrUpcastGap
		}
		steps = append(steps, step)
	}
	u.mu.RUnlock()

	result := Event{Type: original.Type, SchemaVersion: original.SchemaVersion, Payload: append(json.RawMessage(nil), original.Payload...)}
	for _, step := range steps {
		// Never pass the original (or the previous result) to a callback.
		input := append(json.RawMessage(nil), result.Payload...)
		output, err := step(input)
		if err != nil || !json.Valid(output) {
			return Event{}, ErrUpcastFailed
		}
		next := Event{Type: original.Type, SchemaVersion: result.SchemaVersion + 1, Payload: append(json.RawMessage(nil), output...)}
		if err := u.registry.Validate(next); err != nil {
			return Event{}, ErrUpcastFailed
		}
		result = next
	}
	return result, nil
}

// UpcastEnvelope preserves stream identity/version, event ID, server timestamp,
// actor, command, correlation and causation metadata. Only replay-time payload
// and event schema version differ from their stored form.
func (u *Upcasters) UpcastEnvelope(original EventEnvelope) (EventEnvelope, error) {
	converted, err := u.UpcastEvent(Event{Type: original.Type, SchemaVersion: original.SchemaVersion, Payload: original.Payload})
	if err != nil {
		return EventEnvelope{}, err
	}
	result := original
	result.SchemaVersion = converted.SchemaVersion
	result.Payload = converted.Payload
	return result, nil
}

// UpcastHistory is all-or-nothing: an error yields no partial transformed
// result. It never modifies input slices, envelopes or JSON bytes.
func (u *Upcasters) UpcastHistory(history []EventEnvelope) ([]EventEnvelope, error) {
	result := make([]EventEnvelope, 0, len(history))
	for _, stored := range history {
		converted, err := u.UpcastEnvelope(stored)
		if err != nil {
			return nil, err
		}
		result = append(result, converted)
	}
	return result, nil
}
