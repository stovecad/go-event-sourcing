package eventsourcing

import "errors"

var (
	ErrVersionConflict   = errors.New("eventsourcing: expected stream version mismatch")
	ErrUnsupportedSchema = errors.New("eventsourcing: unknown event type or schema version")
	ErrEventGap          = errors.New("eventsourcing: noncontiguous stream version")
	ErrInvalidEvent      = errors.New("eventsourcing: invalid event payload")
)
