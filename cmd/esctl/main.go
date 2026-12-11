// esctl provides read-only, tenant-scoped Event Sourcing diagnostics.
// Domain-specific reducers are not loaded by this standalone CLI.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	es "github.com/stovecad/go-event-sourcing"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "esctl:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("esctl", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	command := flags.String("command", "", "history|check|lag|dead|quarantine")
	org := flags.String("org", "", "trusted organization ID")
	aggregateType := flags.String("type", "", "aggregate type")
	aggregateID := flags.String("id", "", "aggregate ID")
	projector := flags.String("projector", "", "projector name")
	reactor := flags.String("reactor", "", "reactor name")
	generation := flags.Int("generation", 0, "projection generation")
	after := flags.Int64("after", 0, "version for history, event ID for dead letters or quarantine")
	limit := flags.Int("limit", 50, "maximum items to return (1..256)")
	if err := flags.Parse(args); err != nil {
		return fmt.Errorf("invalid arguments: %w", err)
	}
	if flags.NArg() != 0 || *org == "" || *after < 0 || *limit < 1 || *limit > es.MaxProjectionPageEvents {
		return es.ErrInvalidEvent
	}
	switch *command {
	case "history", "check":
		if *aggregateType == "" || *aggregateID == "" {
			return es.ErrInvalidEvent
		}
	case "lag":
		if *aggregateType == "" || *projector == "" || *generation < 1 {
			return es.ErrInvalidEvent
		}
	case "dead", "quarantine":
		if *reactor == "" {
			return es.ErrInvalidEvent
		}
	default:
		return errors.New("command must be history, check, lag, dead or quarantine")
	}
	dsn := os.Getenv("PG_URL")
	if dsn == "" {
		return errors.New("PG_URL must be set (read-only database role recommended)")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	var payload any
	var checkErr error
	switch *command {
	case "history":
		payload, err = es.InspectHistoryPageWithinTx(ctx, tx, es.AggregateKey{
			OrganizationID: *org, AggregateType: *aggregateType, AggregateID: *aggregateID,
		}, *after, *limit)
	case "check":
		payload, err = es.CheckStreamStructureWithinTx(ctx, tx, es.AggregateKey{
			OrganizationID: *org, AggregateType: *aggregateType, AggregateID: *aggregateID,
		})
		if errors.Is(err, es.ErrEventGap) {
			checkErr = err
			err = nil // print the failed structural report before exiting nonzero
		}
	case "lag":
		payload, err = es.InspectProjectionLagWithinTx(ctx, tx, es.ProjectionScope{
			Projector: *projector, OrganizationID: *org, AggregateType: *aggregateType,
		}, *generation)
	case "dead":
		payload, err = es.ListDeadLettersWithinTx(ctx, tx, *org, *reactor, *after, *limit)
	case "quarantine":
		payload, err = es.ListReactorSchemaQuarantinesWithinTx(ctx, tx, *org, *reactor, *after, *limit)
	}
	if err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	if err := enc.Encode(payload); err != nil {
		return err
	}
	return checkErr
}
