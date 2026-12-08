# Security

Do not expose raw tenant IDs, event payloads, snapshot writes, operator tools or reactor controls as authorization boundaries. Authenticate and authorize each resource in trusted application code. Recheck grants and stream versions in the authoritative transaction.

Use least-privilege database roles, protect event payloads and metadata, redact secrets from validators and logs, and keep credentials out of fixtures. Never use real customer data for tests. The test harness can drop and truncate named tables in a disposable fixture; use only a dedicated loopback PostgreSQL 16 instance, database es105_test and role es105, with explicit opt-in.

Report suspected vulnerabilities through [GitHub private vulnerability reporting](https://github.com/stovecad/go-event-sourcing/security/advisories/new) when available. Do not post credentials, private data or exploit details in public issues. If private reporting is unavailable, request a private contact channel without disclosing vulnerability details. Release maintainers must verify the reporting channel before publication. Supported release versions will be documented after the first release.
