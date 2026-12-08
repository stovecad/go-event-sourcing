package eventsourcing

// Anchor on a single row so a missing stream head still returns an explicit
// observation. The schema guarantees nonnegative head versions; -1 is only
// the query's missing-head sentinel. The indexed EXISTS is evaluated only
// when no head is visible, in the SAME PostgreSQL statement snapshot.
const streamHeadAnchor = `FROM (SELECT 1) anchor
LEFT JOIN es_stream_heads h
 ON h.org_id=$1 AND h.aggregate_type=$2 AND h.aggregate_id=$3`

const streamOrphanExpression = `CASE WHEN h.head_version IS NULL THEN EXISTS (
 SELECT 1 FROM es_stored_events
 WHERE org_id=$1 AND aggregate_type=$2 AND aggregate_id=$3
) ELSE false END`

const streamHeadObservationQuery = `SELECT COALESCE(h.head_version,-1::bigint),
 ` + streamOrphanExpression + `
` + streamHeadAnchor
