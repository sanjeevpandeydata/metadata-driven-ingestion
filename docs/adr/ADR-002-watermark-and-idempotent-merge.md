# ADR-002 — Write first, watermark second, MERGE absorbs replay

## Context

Incremental ingestion must answer one question after any crash: were rows
lost, duplicated, or neither? The two writes involved — the data write to
Bronze and the watermark update — cannot be made atomic across tables, so
their order decides the failure mode.

## Decision

Write the data first; advance the watermark only after the write succeeds,
and only to the maximum value actually written. Incremental writes are
MERGE (upsert) on the primary key, after deduplicating the batch to the
latest row per key. Delivery is therefore at-least-once, and the landed
result is exactly-once: a crash between write and watermark update replays
the overlap, and the MERGE absorbs it.

## Alternatives considered

- **Watermark first, then write:** a crash between them loses rows
  permanently and silently — the one failure mode ingestion must never
  have.
- **Append-only Bronze with downstream deduplication:** simpler writes, but
  every downstream reader inherits the dedup burden and Bronze stops being
  a trustworthy current-state landing.
- **Exactly-once via transactional outbox / change data capture:** the
  right answer where the source supports it, but it is a per-source
  integration, not something a generic engine can assume.

## Consequences

Replays are safe and boring, which is what makes restart, single-source
retry, and backfill simple operations instead of incidents. The cost: the
primary key must be a real business key, the watermark column must be
monotonic in the source, and hard deletes are not propagated — surfaced by
reconciliation rather than hidden.
