package eventsourcing

// RehydrateUpcast rebuilds aggregate state by applying pure upcaster chains
// before dispatching legacy events to CURRENT-version partial handlers.
// It does not alter persisted event records, emit outbox rows or call reactors.
// The original stream key and contiguous versions are validated BEFORE any
// upcaster callback runs; failures leave committed and working state intact.
func (a *AggregateRoot[S]) RehydrateUpcast(history []EventEnvelope, upcasters *Upcasters) error {
	if upcasters == nil {
		return ErrInvalidEvent
	}
	if len(a.pending) != 0 {
		return ErrPendingEvents
	}
	return a.consumeHistoryWithUpcasters(a.initial, 0, history, upcasters)
}

// ApplyHistoryUpcast consumes the next contiguous committed segment of a
// persisted stream, reusing the same pinned upcaster chain as RehydrateUpcast.
func (a *AggregateRoot[S]) ApplyHistoryUpcast(history []EventEnvelope, upcasters *Upcasters) error {
	if upcasters == nil {
		return ErrInvalidEvent
	}
	if len(a.pending) != 0 {
		return ErrPendingEvents
	}
	return a.consumeHistoryWithUpcasters(a.committed, a.version, history, upcasters)
}
