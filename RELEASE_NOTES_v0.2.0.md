# Go Event Sourcing v0.2.0 — release notes

Published December 8, 2026. See the [published release](https://github.com/stovecad/go-event-sourcing/releases/tag/v0.2.0).

### Developer experience
- New pure-Go `estest` aggregate testing toolkit: Given/When/Then, synthetic history, real replay/upcasting and typed state/event/error assertions. Test domain behavior without PostgreSQL; these tests do not prove durable transactions.

### Reliability
- Fix historical reactor discovery starvation under sustained writes: persist a finite tenant/reactor pass ceiling, reset it atomically with the scan cursor and delivery registration. Late lower-ID commits are revisited under retained eligibility and continued successful committed seeding. Existing caps of 2048 scanned source rows and 64 inserted deliveries per seed step remain. No absolute I/O, latency or exactly-once guarantee.
- Add the public name `MaxEventQueryEventTypes` for the existing 32-entry limit. Preserve nil Registry error identity (`ErrUnsupportedSchema` for otherwise valid append input).
- Clarify JSONB and acknowledgment: after physical COMMIT, acknowledge the original append-returned envelopes, not JSONB-reloaded history. JSONB can reorder keys, collapse duplicate keys and normalize numeric spellings. Resolve uncertain outcomes using durable receipt/history; domain callbacks must not depend on JSON spelling.

### Upgrade required
Go 1.25.0 minimum, PostgreSQL 16 tested, dependency pins unchanged. Seven explicit migrations; original six byte-identical. Apply additive 0007 before new workers, stop and drain all old historical seed workers before activation. Do not mix old/new seeders. For rollback, drain new workers, reset affected cursors to zero/NULL transactionally, retain the added schema and deliveries, then resume old workers (old behavior loses the finite-pass guarantee). See [upgrade guide](REACTOR_SEED_UPGRADE.md).

Install: `go get github.com/stovecad/go-event-sourcing@v0.2.0`.

Combined functional master passed real PG16/race, pure estest, migration integrity and locked consumer qualification ([CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48057932347)). [Final release CI](https://github.com/stovecad/go-event-sourcing/actions/runs/48061164594) passed before publication. No production deployment, performance or real network-failure qualification. Research discovery and later handler/PG testing harness work are not included.
