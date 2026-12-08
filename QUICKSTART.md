# Quickstart

Start here if you are integrating a Go domain for the first time. The module is
`github.com/stovecad/go-event-sourcing` (Go 1.25.0 or later; use a supported patch release).
It is a PostgreSQL library, not an HTTP service, command bus or authorization
provider. Read [Developer contract](API.md) before adopting.

## 1. Prepare the environment

Use the repository-pinned module/dependencies. The application applies the six numbered migrations explicitly in order. Retrieve
exact bytes with `es.MigrationSQL("0001_init.sql")` and subsequent names; the
library never executes migration SQL.
Use a separate disposable PostgreSQL 16 database for tests. See the
[README](README.md) for the actual fixture and test environment contract.
Never point a test reset or benchmark at a shared or production database.

For pure Go tests, from the module directory:

```sh
go test -short ./...
go vet ./...
```

## 2. Define the domain

Example: an aggregate of named labels. A trusted application resolves
the stream key; the domain defines payload types, invariants, pure reducers
and deep copying. Each event has a stable type and its own schema version.

```go
package labels

import (
    "errors"
    es "github.com/stovecad/go-event-sourcing"
)

type State struct { Labels []string }
type Added struct { Label string `json:"label"` }

var AddedV1 = es.TypedEventCodec[Added]{
    Type: "LabelAdded", SchemaVersion: 1,
    Validate: func(e Added) error {
        if e.Label == "" { return errors.New("empty label") }
        return nil
    },
}

// Call once during trusted startup, before starting any readers.
func Register(registry *es.Registry) error {
    return AddedV1.Register(registry)
}

func New(key es.AggregateKey, registry *es.Registry) (*es.AggregateRoot[State], error) {
    root, err := es.NewAggregateRoot(key, State{}, func(s State) (State, error) {
        return State{Labels: append([]string(nil), s.Labels...)}, nil
    }, registry)
    if err != nil { return nil, err }
    handler, err := es.TypedAggregateReducer(AddedV1, func(s *State, e Added) error {
        s.Labels = append(s.Labels, e.Label)
        return nil
    })
    if err != nil { return nil, err }
    err = root.AddPartial(es.AggregatePartial[State]{
        Name: "labels",
        Handlers: map[es.EventSignature]es.AggregateReducer[State]{
            AddedV1.Signature(): handler,
        },
    })
    if err != nil { return nil, err }
    return root, nil
}

// Domain command: check invariants here; Record only stages events.
func Add(root *es.AggregateRoot[State], label string) error {
    state, err := root.State()
    if err != nil { return err }
    for _, existing := range state.Labels {
        if existing == label { return nil } // domain-defined no-op
    }
    event, err := AddedV1.Encode(Added{Label: label})
    if err != nil { return err }
    return root.Record(event)
}
```

## 3. Connect persistence

Create a shared registry and Store at startup:

```go
registry := es.NewRegistry()
if err := labels.Register(registry); err != nil { return err }
store := es.Store{Registry: registry}
```

For each command, create a private root. Use bounded history or snapshot restore
until complete, evaluate the domain command, and append pending events in
the authoritative application transaction. The application checks fresh
permissions, expected version, command identity and writes a receipt together
with its authoritative mutations. Only acknowledge the root after actual
COMMIT. See [the integration contract](API.md).

Do not share a mutable root across concurrent requests. Registry/upcaster
configuration must be complete before use. A projector or snapshot is not
a substitute for current authorization.

## 4. Next steps

See [API and integration contract](API.md), [limitations](LIMITATIONS.md), and the runnable synthetic example in `examples/labels`.
