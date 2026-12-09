package eventsourcing

import (
	"embed"
	"fmt"
	"io/fs"
)

//go:embed migrations/0001_init.sql migrations/0002_snapshots.sql migrations/0003_projection_generations.sql migrations/0004_reactors.sql migrations/0005_reactor_seed_scan.sql migrations/0006_reactor_inflight_lease_idx.sql migrations/0007_reactor_seed_pass_ceiling.sql migrations/0008_integration_events.sql migrations/0009_durable_timers.sql migrations/0010_inbox_receipts.sql
var migrationSQLFS embed.FS

// MigrationSQL returns an independent copy of the exact numbered SQL migration.
// name must be a supported basename, without a path. It returns an error
// wrapping fs.ErrNotExist for unknown names. It never connects to a database,
// executes SQL or records migration state; the caller owns migration execution.
func MigrationSQL(name string) ([]byte, error) {
	switch name {
	case "0001_init.sql",
		"0002_snapshots.sql",
		"0003_projection_generations.sql",
		"0004_reactors.sql",
		"0005_reactor_seed_scan.sql",
		"0006_reactor_inflight_lease_idx.sql",
		"0007_reactor_seed_pass_ceiling.sql",
		"0008_integration_events.sql",
		"0009_durable_timers.sql",
		"0010_inbox_receipts.sql":
		return migrationSQLFS.ReadFile("migrations/" + name)
	default:
		return nil, fmt.Errorf("migration %q: %w", name, fs.ErrNotExist)
	}
}
