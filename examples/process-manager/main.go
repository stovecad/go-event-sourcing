package main

import (
	"fmt"
	"os"

	es "github.com/stovecad/go-event-sourcing"
)

// The executable demonstrates pure staging without a database. The actual
// caller-owned PostgreSQL recipe is exercised by the accompanying PG tests;
// this command does not connect to a database or claim a durable commit.
func main() {
	s := scope{Context: "example", Key: es.AggregateKey{OrganizationID: "tenant", AggregateType: "process.reservation.v1", AggregateID: "one"}}
	store, err := newStore()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	root, err := newRoot(s, store)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	before, err := root.State()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	after, err := transition(before, start, es.TimerRef{}, "2099-01-01T00:00:00Z")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	event, err := codec.Encode(change{Kind: start, Before: before, After: after})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := root.Record(event); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Printf("staged phase: %s; committed version: %d; pending: %d\n", after.Phase, root.Version(), len(root.PendingEvents()))
}
