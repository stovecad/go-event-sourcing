package eventsourcing

import (
	"encoding/json"
	"fmt"
	"sync"
)

// EventValidator validates a typed event at its pinned numeric schema version.
// Do not resolve event names from an untrusted payload using reflection.
type EventValidator func(json.RawMessage) error

type jsonbParityCheck func(json.RawMessage) error

type eventValidation struct {
	read          EventValidator
	prepareAppend func(json.RawMessage) (jsonbParityCheck, error)
}

type Registry struct {
	mu         sync.RWMutex
	validators map[string]map[int]eventValidation
}

func NewRegistry() *Registry { return &Registry{validators: make(map[string]map[int]eventValidation)} }

func (r *Registry) Register(eventType string, version int, validate EventValidator) error {
	return r.register(eventType, version, eventValidation{read: validate})
}

func (r *Registry) register(eventType string, version int, validation eventValidation) error {
	if r == nil || eventType == "" || version <= 0 || validation.read == nil {
		return ErrUnsupportedSchema
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.validators == nil {
		r.validators = make(map[string]map[int]eventValidation)
	}
	versions := r.validators[eventType]
	if versions == nil {
		versions = make(map[int]eventValidation)
		r.validators[eventType] = versions
	}
	if _, exists := versions[version]; exists {
		return fmt.Errorf("%w: duplicate %s v%d", ErrUnsupportedSchema, eventType, version)
	}
	versions[version] = validation
	return nil
}

// Validate copies caller payload for callbacks, and never leaks callback errors.
func (r *Registry) Validate(ev Event) error {
	validation := r.validationFor(ev)
	if validation.read == nil {
		return ErrUnsupportedSchema
	}
	if err := validation.read(append(json.RawMessage(nil), ev.Payload...)); err != nil {
		return ErrInvalidEvent
	}
	return nil
}

func (r *Registry) validateForAppend(ev Event) (jsonbParityCheck, error) {
	validation := r.validationFor(ev)
	if validation.read == nil {
		return nil, ErrUnsupportedSchema
	}
	payload := append(json.RawMessage(nil), ev.Payload...)
	if validation.prepareAppend != nil {
		check, err := validation.prepareAppend(payload)
		if err != nil {
			return nil, ErrInvalidEvent
		}
		return check, nil
	}
	if err := validation.read(payload); err != nil {
		return nil, ErrInvalidEvent
	}
	return nil, nil
}

func (r *Registry) validationFor(ev Event) eventValidation {
	if r == nil || !json.Valid(ev.Payload) {
		return eventValidation{}
	}
	r.mu.RLock()
	validation := r.validators[ev.Type][ev.SchemaVersion]
	r.mu.RUnlock()
	return validation
}
