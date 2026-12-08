# Changelog

## Unreleased

Initial standalone extraction of the existing Go Event Sourcing implementation. Retains the package API, PostgreSQL schema, migration bytes and regression suite. The initial public module requires Go 1.25.0 and pins pgx/v5 v5.9.2 and golang.org/x/text v0.41.0 for targeted dependency remediation. Adds read-only embedded migration distribution for installed consumers. Module path changes to github.com/stovecad/go-event-sourcing. No automatic migrations or production activation. See LIMITATIONS.md. A version tag and release notes require verified release CI.
