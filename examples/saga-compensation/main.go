package main

import (
	"fmt"
	"os"

	es "github.com/stovecad/go-event-sourcing"
)

// Pure illustration only. The PG tests execute the caller-owned transaction
// recipe; this executable never connects to a live database or provider.
func main() {
	s := scope{Context: "demo", Key: es.AggregateKey{OrganizationID: "tenant", AggregateType: "process.fulfillment-saga", AggregateID: "order-1"}}
	current := state{Scope: s}
	const now = "2026-01-01T00:00:00Z"
	inputs := []input{
		{Kind: start, Due: "2026-01-01T01:00:00Z"},
		{Kind: forward, Step: 0, Attempt: 1, Action: s.action(0, forward), Outcome: success, Resource: "stock-1", Evidence: "reserved-stock"},
		{Kind: forward, Step: 1, Attempt: 1, Action: s.action(1, forward), Outcome: noEffect, Evidence: "carrier-definitive-no-effect"},
		{Kind: release, Step: 0, Attempt: 1, Action: s.action(0, release), Outcome: success, Resource: "stock-1", Evidence: "released-stock"},
	}
	for _, in := range inputs {
		ch, err := transition(current, in, now)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		current = ch.After
		fmt.Printf("%s -> %s", in.Kind, current.phase())
		if ch.Intent != (intent{}) {
			fmt.Printf("; intent %s step=%d attempt=%d", ch.Intent.Direction, ch.Intent.Step, ch.Intent.Attempt)
		}
		fmt.Println()
	}
	fmt.Println("pure illustration; no durable commit or provider execution")
}
