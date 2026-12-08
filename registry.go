package eventsourcing

import (
	"encoding/json"
	"fmt"
	"sync"
)

// EventValidator validates a typed event at its pinned numeric schema version.
// Do not resolve event names from an untrusted payload using reflection.
type EventValidator func(json.RawMessage) error

type Registry struct {
	mu         sync.RWMutex
	validators map[string]map[int]EventValidator
}

func NewRegistry() *Registry { return &Registry{validators: make(map[string]map[int]EventValidator)} }
func (r *Registry) Register(eventType string, version int, validate EventValidator) error {
	if r == nil || eventType == "" || version <= 0 || validate == nil {
		return ErrUnsupportedSchema
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.validators == nil {
		r.validators = make(map[string]map[int]EventValidator)
	}
	versions := r.validators[eventType]
	if versions == nil {
		versions = make(map[int]EventValidator)
		r.validators[eventType] = versions
	}
	if _, exists := versions[version]; exists {
		return fmt.Errorf("%w: duplicate %s v%d", ErrUnsupportedSchema, eventType, version)
	}
	versions[version] = validate
	return nil
}

// Validate copies caller payload for callbacks, and never leaks callback errors.
func (r *Registry) Validate(ev Event) error {
	if r == nil || !json.Valid(ev.Payload) {
		return ErrUnsupportedSchema
	}
	r.mu.RLock()
	var validate EventValidator
	if r.validators != nil {
		validate = r.validators[ev.Type][ev.SchemaVersion]
	}
	r.mu.RUnlock()
	if validate == nil {
		return ErrUnsupportedSchema
	}
	if err := validate(append(json.RawMessage(nil), ev.Payload...)); err != nil {
		return ErrInvalidEvent
	}
	return nil
}
