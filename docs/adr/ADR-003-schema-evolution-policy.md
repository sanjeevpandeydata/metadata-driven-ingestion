# ADR-003 — Schema evolution is a per-source policy

## Context

Upstream schemas change. Treating every change as fatal makes ingestion
brittle against harmless additive columns; accepting every change silently
lets a renamed or retyped column corrupt Bronze and every downstream
reader. Sources differ: some have fixed contracts, others add fields
routinely.

## Decision

Each source declares a `schema_policy`. STRICT blocks any change from the
registered schema. EVOLVE accepts additive columns, registers a new schema
version in `schema_registry`, and relies on Delta schema auto-merge on
write. Two changes block under both policies: a dropped column, and a type
change. The first load registers the baseline version. A new version is
registered only after the data write succeeds.

## Alternatives considered

- **Always evolve (accept everything):** zero friction, until a rename
  lands as drop-plus-add and downstream joins quietly produce nulls.
- **Always strict:** safest, but a routine new field becomes an incident
  and an on-call page for every source, however harmless.
- **Schema inference with no registry:** nothing to compare against, so
  drift is undetectable by construction.

## Consequences

Drift becomes a recorded decision per source, with version history.
STRICT sources fail loudly before writing anything, which is the correct
signal for a contract change. The cost: someone must own the acceptance
decision when STRICT blocks, and type changes require a deliberate
migration — both covered in the runbook rather than automated away.
