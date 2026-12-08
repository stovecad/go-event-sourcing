// Package eventsourcing is a reusable PostgreSQL Event Sourcing core.
// The application is the trusted transaction and authorization authority;
// this package never commits a command transaction on behalf of the caller.
package eventsourcing

// Store owns ES persistence only. The application owns actor, ACL, grants, and COMMIT.
type Store struct{ Registry *Registry }
