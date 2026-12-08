package eventsourcing

import (
	"encoding/json"
	"time"
)

// AggregateKey identifies a stream. These three identifiers must be resolved
// or authorized by the caller; a browser-supplied organization is not trusted.
type AggregateKey struct {
	OrganizationID string
	AggregateType  string
	AggregateID    string
}

type ExpectedVersion int64

type Event struct {
	Type          string
	SchemaVersion int
	Payload       json.RawMessage
}

type EventEnvelope struct {
	EventID          int64 // unique identity, NEVER an ordering/high-water cursor
	Key              AggregateKey
	StreamVersion    int64
	Type             string
	SchemaVersion    int
	Payload          json.RawMessage
	CommitID         string
	Ordinal          int
	CommandID        string
	ActorID          string // verified by trusted application; never client-sourced
	CorrelationID    string
	CausationID      string
	ServerOccurredAt time.Time
}

type EventMetadata struct {
	CommitID      string
	CommandID     string
	ActorID       string
	CorrelationID string
	CausationID   string
}
