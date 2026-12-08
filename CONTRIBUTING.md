# Contributing

Use small changes with focused regressions. Preserve public APIs and error identities, transaction ownership, migration bytes and domain-independent behavior. Do not introduce automatic DDL or another event writer. Use synthetic fixtures only.

The module requires Go 1.25.0 or later. Use a supported patch release and the exact toolchain selected by CI for qualification.

From the module root, with Go matching the pinned module/toolchain policy:

```sh
export GOWORK=off
go mod download all
go mod verify
go vet -mod=readonly ./...
go test -mod=readonly ./...
go build -mod=readonly ./cmd/esctl
go run -mod=readonly ./examples/labels
```

Format Go changes with gofmt. Pure Go runs without PostgreSQL skip database tests; that is not real-PG qualification. For full tests provision an isolated, disposable PostgreSQL 16 instance on loopback, database es105_test, role es105, and a dedicated fixture password. Set PG_URL to that instance and ES105_DISPOSABLE_ONLY=1 and ES105_REQUIRE_PG=1, then run `go test -mod=readonly -count=1 -race -v ./...`. The guard refuses unsafe configurations; never bypass it. Optional planner/load tests are separate. Public CI must not use private infrastructure or secrets.

Describe changes and their compatibility implications in pull requests. License and attribution obligations must be respected.
