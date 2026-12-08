package main

import (
	"errors"
	"fmt"

	es "github.com/stovecad/go-event-sourcing"
)

type State struct{ Labels []string }
type Added struct {
	Label string `json:"label"`
}

func run() error {
	registry := es.NewRegistry()
	codec := es.TypedEventCodec[Added]{
		Type: "LabelAdded", SchemaVersion: 1,
		Validate: func(e Added) error {
			if e.Label == "" {
				return errors.New("empty label")
			}
			return nil
		},
	}
	if err := codec.Register(registry); err != nil {
		return err
	}
	root, err := es.NewAggregateRoot(es.AggregateKey{
		OrganizationID: "demo", AggregateType: "labels", AggregateID: "sample",
	}, State{}, func(s State) (State, error) {
		return State{Labels: append([]string(nil), s.Labels...)}, nil
	}, registry)
	if err != nil {
		return err
	}
	handler, err := es.TypedAggregateReducer(codec, func(s *State, e Added) error {
		s.Labels = append(s.Labels, e.Label)
		return nil
	})
	if err != nil {
		return err
	}
	if err := root.AddPartial(es.AggregatePartial[State]{
		Name: "labels",
		Handlers: map[es.EventSignature]es.AggregateReducer[State]{
			codec.Signature(): handler,
		},
	}); err != nil {
		return err
	}
	event, err := codec.Encode(Added{Label: "example"})
	if err != nil {
		return err
	}
	if err := root.Record(event); err != nil {
		return err
	}
	state, err := root.State()
	if err != nil {
		return err
	}
	fmt.Printf("staged labels: %v; pending events: %d\n", state.Labels, len(root.PendingEvents()))
	return nil
}

func main() {
	if err := run(); err != nil {
		panic(err)
	}
}
