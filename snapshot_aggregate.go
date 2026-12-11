package eventsourcing

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// SnapshotFromAggregate serializes only committed state. Pending events are
// never allowed into a snapshot even if the working state looks correct.
func SnapshotFromAggregate[S any](root *AggregateRoot[S], codec SnapshotCodec[S]) (Snapshot, error) {
	if root == nil || root.clone == nil || root.version < 1 || len(root.pending) != 0 || codec.SchemaVersion < 1 || codec.Encode == nil || codec.Decode == nil {
		return Snapshot{}, ErrInvalidSnapshot
	}
	state, err := root.clone(root.committed)
	if err != nil {
		return Snapshot{}, ErrInvalidSnapshot
	}
	encoded, err := codec.Encode(state)
	if err != nil {
		return Snapshot{}, ErrInvalidSnapshot
	}
	return NewSnapshot(root.key, root.version, codec.SchemaVersion, encoded)
}

// SnapshotRestoreReport identifies fallback without exposing private payloads.
// A hash detects corruption, NOT a malicious party able to rewrite the DB.
type SnapshotRestoreReport struct {
	UsedSnapshot      bool
	SnapshotVersion   int64
	RejectedSnapshots int
	ReplayedEvents    int
}

// SaveAggregateSnapshotWithinTx is the normal trusted domain write path.
// The caller must have physically committed the source events before calling
// AcceptCommitted or rehydrating the root, and owns this separate transaction.
func SaveAggregateSnapshotWithinTx[S any](ctx context.Context, tx pgx.Tx, root *AggregateRoot[S], codec SnapshotCodec[S]) error {
	if tx == nil {
		return ErrInvalidSnapshot
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	snapshot, err := SnapshotFromAggregate(root, codec)
	if err != nil {
		return err
	}
	return (SnapshotStore{}).SaveWithinTx(ctx, tx, snapshot)
}

// RestoreAggregateWithinTx uses the canonical resource-budgeted replay API.
// It retries with a smaller page when events exceed the cumulative byte limit.
// The aggregate is published only once a complete page is observed. No head
// lock is held during restoration; the caller must still use expected-version
// CAS for a subsequent command. Continuous growth or slow work can time out.
func RestoreAggregateWithinTx[S any](ctx context.Context, tx pgx.Tx, store Store, root *AggregateRoot[S], codec SnapshotCodec[S], upcasters *Upcasters) (SnapshotRestoreReport, error) {
	return restoreAggregateWithinTx(ctx, tx, store, root, codec, AggregateReplayBudget{
		MaxEvents: MaxProjectionPageEvents, MaxEventBytes: MaxAggregateReplayEventBytes,
		MaxPageBytes: MaxAggregateReplayPageBytes, PageTimeout: 10 * time.Second,
	}, upcasters, true)
}

// RestoreAggregateBudgetedWithinTx restores from the newest usable candidate,
// then uses bounded pages of canonical events. Invalid candidates may fall
// back; source gaps, SQL errors, budget failures and cancellation fail closed.
// Each page and the entire call have cooperative deadlines. The entire restore
// shares one deadline (including candidate retries), capped at 60 seconds.
// Callers can use a shorter context deadline. For very large histories, use
// the existing page API in separate short transactions to rebuild a private root.
// No external effects, source writes or automatic COMMIT are performed.
func RestoreAggregateBudgetedWithinTx[S any](ctx context.Context, tx pgx.Tx, store Store, root *AggregateRoot[S], codec SnapshotCodec[S], budget AggregateReplayBudget, upcasters *Upcasters) (SnapshotRestoreReport, error) {
	return restoreAggregateWithinTx(ctx, tx, store, root, codec, budget, upcasters, false)
}

func restoreAggregateWithinTx[S any](ctx context.Context, tx pgx.Tx, store Store, root *AggregateRoot[S], codec SnapshotCodec[S], budget AggregateReplayBudget, upcasters *Upcasters, shrinkPages bool) (SnapshotRestoreReport, error) {
	var report SnapshotRestoreReport
	if tx == nil || root == nil || !snapshotKeyValid(root.key) || root.clone == nil ||
		len(root.pending) != 0 || codec.SchemaVersion < 1 || codec.Decode == nil || codec.Encode == nil ||
		store.Registry == nil || root.registry != store.Registry || !budget.valid() ||
		(upcasters != nil && upcasters.registry != store.Registry) {
		return report, ErrInvalidSnapshot
	}
	restoreCtx, cancel := context.WithTimeout(ctx, MaxAggregateReplayPageTime)
	defer cancel()
	if err := restoreCtx.Err(); err != nil {
		return report, err
	}
	// Read the initial visible head without blocking writers. Every replay
	// page subsequently obtains its own consistent head+events statement view.
	var head int64
	err := tx.QueryRow(restoreCtx, `SELECT head_version FROM es_stream_heads WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3`,
		root.key.OrganizationID, root.key.AggregateType, root.key.AggregateID).Scan(&head)
	if errors.Is(err, pgx.ErrNoRows) {
		head = 0
	} else if err != nil {
		return report, err
	}
	candidates, err := (SnapshotStore{}).loadCandidatesWithinTx(restoreCtx, tx, root.key)
	if err != nil {
		return report, err
	}
	for _, candidate := range candidates {
		if err := restoreCtx.Err(); err != nil {
			return SnapshotRestoreReport{}, err
		}
		if candidate.StreamVersion > head || candidate.StateSchemaVersion != codec.SchemaVersion || VerifySnapshot(candidate) != nil {
			report.RejectedSnapshots++
			continue
		}
		decoded, err := codec.Decode(append(json.RawMessage(nil), candidate.State...))
		if err != nil {
			report.RejectedSnapshots++
			continue
		}
		staged, err := snapshotStagedRoot(root, decoded, candidate.StreamVersion)
		if err != nil {
			report.RejectedSnapshots++
			continue
		}
		replayed, err := replaySnapshotSuffix(restoreCtx, tx, store, &staged, head, budget, upcasters, shrinkPages)
		if err != nil {
			// A domain reducer can reject an otherwise decodable cached
			// state. Retry an older candidate, but never hide infrastructure,
			// source continuity or resource/cancellation failures.
			if errors.Is(err, ErrInvalidEvent) || errors.Is(err, ErrUnsupportedSchema) {
				report.RejectedSnapshots++
				continue
			}
			return SnapshotRestoreReport{}, err
		}
		if err := restoreCtx.Err(); err != nil {
			return SnapshotRestoreReport{}, err
		}
		*root = staged
		report.UsedSnapshot = true
		report.SnapshotVersion = candidate.StreamVersion
		report.ReplayedEvents = replayed
		return report, nil
	}
	staged, err := snapshotStagedRoot(root, root.initial, 0)
	if err != nil {
		return SnapshotRestoreReport{}, err
	}
	replayed, err := replaySnapshotSuffix(restoreCtx, tx, store, &staged, head, budget, upcasters, shrinkPages)
	if err != nil {
		return SnapshotRestoreReport{}, err
	}
	if err := restoreCtx.Err(); err != nil {
		return SnapshotRestoreReport{}, err
	}
	*root = staged
	report.ReplayedEvents = replayed
	return report, nil
}

func snapshotStagedRoot[S any](root *AggregateRoot[S], state S, version int64) (AggregateRoot[S], error) {
	staged := *root
	working, err := root.clone(state)
	if err != nil {
		return staged, ErrInvalidSnapshot
	}
	if err := staged.publishReplayedState(working, version); err != nil {
		return staged, ErrInvalidSnapshot
	}
	return staged, nil
}

func replaySnapshotSuffix[S any](ctx context.Context, tx pgx.Tx, store Store, staged *AggregateRoot[S], initialHead int64, budget AggregateReplayBudget, upcasters *Upcasters, shrinkPages bool) (int, error) {
	// Start near the visible suffix size so a short, large history does not
	// retry several page counts that would all select the same events.
	if remaining := initialHead - staged.version; shrinkPages && remaining > 0 && remaining < int64(budget.MaxEvents) {
		budget.MaxEvents = int(remaining)
	}
	total := 0
	for {
		page, err := ReplayAggregatePageBudgetedWithinTx(ctx, tx, store, staged, budget, upcasters)
		if shrinkPages && errors.Is(err, ErrReplayBudgetExceeded) && budget.MaxEvents > 1 {
			budget.MaxEvents = (budget.MaxEvents + 1) / 2
			continue
		}
		if err != nil {
			return 0, err
		}
		total += page.Applied
		if page.Complete {
			return total, nil
		}
	}
}
