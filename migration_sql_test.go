package eventsourcing_test

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	es "github.com/stovecad/go-event-sourcing"
)

func TestMigrationSQLExactBytesAndIndependentCopies(t *testing.T) {
	for _, name := range []string{
		"0001_init.sql",
		"0002_snapshots.sql",
		"0003_projection_generations.sql",
		"0004_reactors.sql",
		"0005_reactor_seed_scan.sql",
		"0006_reactor_inflight_lease_idx.sql",
		"0007_reactor_seed_pass_ceiling.sql",
		"0008_integration_events.sql",
		"0009_durable_timers.sql",
		"0010_inbox_receipts.sql",
	} {
		t.Run(name, func(t *testing.T) {
			want, err := os.ReadFile(filepath.Join("migrations", name))
			if err != nil {
				t.Fatal(err)
			}
			got, err := es.MigrationSQL(name)
			if err != nil || len(got) == 0 || !bytes.Equal(got, want) {
				t.Fatalf("migration %s mismatch: %v", name, err)
			}
			got[0] ^= 0xff
			again, err := es.MigrationSQL(name)
			if err != nil || !bytes.Equal(again, want) {
				t.Fatalf("migration %s not independent: %v", name, err)
			}
		})
	}
}

func TestMigrationSQLRejectsNoncanonicalNames(t *testing.T) {
	for _, name := range []string{"", "0007_unknown.sql", "migrations/0001_init.sql", "../0001_init.sql", "/0001_init.sql", "./0001_init.sql", "0001_init.SQL", "README.md"} {
		got, err := es.MigrationSQL(name)
		if got != nil || !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("name %q: expected not found, got %v", name, err)
		}
	}
}
