# ADR-001 — Sources are config, not code

## Context

Ingestion estates grow table by table. When each source is its own
notebook, the watermark logic, schema handling, and logging are copied
every time and drift apart; onboarding is a coding task with a review
cycle, and "which tables loaded?" has no single answer.

## Decision

One engine notebook; every source is an entry in `config/sources.json`
declaring type, location, target, load type, watermark column, primary
key, schema policy, and enabled flag. The engine mirrors the config into
the `ingestion_config` registry table each run so the estate is queryable.
The only source-specific code is the reader dispatch on `source_type`.

## Alternatives considered

- **One notebook per source** (the status quo this replaces): full freedom
  per table, but N copies of the same correctness logic and no estate-wide
  audit.
- **A code-generated pipeline per source** (templating notebooks from
  metadata): keeps per-source artefacts, but generated code still has to be
  reviewed, versioned, and debugged per table.
- **An external ingestion product**: capable, but adds a platform to run
  and pay for, and its watermark/schema semantics become someone else's
  decisions.

## Consequences

Onboarding is a reviewed config change plus a filtered engine run.
Correctness logic exists once and is tested once. The cost: genuinely
bespoke source handling must fit the reader dispatch or wait for a new
`source_type`, and config quality becomes critical — the engine therefore
validates required fields up front and fails fast naming the source.
