# Runbook — Metadata-Driven Ingestion Framework

## First checks for any problem

1. Query the latest run log rows:
   `SELECT * FROM main.ingestion_framework.ingestion_run_log ORDER BY finished_at DESC LIMIT 20`
2. Check current watermarks:
   `SELECT * FROM main.ingestion_framework.ingestion_watermark`
3. Check registered schemas:
   `SELECT * FROM main.ingestion_framework.schema_registry ORDER BY table_name, schema_version`

The run log's `error_message` names the source and the cause. Start there.

## A source FAILED

- **Read the error first.** It distinguishes a landing problem (file or
  table missing), a schema block (drift), and a write problem.
- **Landing problem:** fix the upstream delivery, then retry only that
  source — re-run `02_ingestion_engine` with `source_filter` set to the
  source name. Other sources are unaffected and do not need a re-run.
- **Do not** edit the watermark by hand to "skip past" a failure. The
  watermark only moves past successfully written data; forcing it forward
  loses rows silently.
- If the source must stay down, set `enabled` to `false` in
  `config/sources.json` so runs log it SKIPPED instead of FAILED, and
  record why in the change description.

## Schema drift blocked a load

The error message names the table and the offending columns.

- **New column under STRICT:** confirm with the source owner that the column
  is intentional. If yes, either switch the source to EVOLVE in config
  (permanent, for sources that add fields routinely) or accept this one
  change by registering the new schema version manually after reviewing
  downstream impact — then retry the single source.
- **Dropped column:** always blocked. Find out whether the source renamed
  it (a rename looks like drop + add) or removed it. Downstream readers
  must be updated before any acceptance; there is no config switch for
  this, by design.
- **Type change:** always blocked. Decide the target type explicitly,
  migrate the Bronze table deliberately, register the new schema version,
  then retry. Never let the engine guess a cast.
- After any acceptance, run `05_audit_reconciliation` before declaring the
  source healthy.

## A watermark looks wrong

- **Watermark ahead of the data** (rows exist in the source but never
  land): check whether the source backdates `updated_at`/`modified_ts`/
  `event_ts`. The filter reads strictly greater values, so backdated
  updates are invisible. Fix the source contract, or backfill (below) as a
  one-off. A source that cannot keep a monotonic watermark needs change
  data capture, not this framework's filter.
- **Watermark behind the data** (replays every run): usually a crash
  between write and watermark update, or a manual rewind. One replay is
  harmless — the MERGE absorbs it. If it repeats, check the run log for
  failures after the write step.
- **No watermark row:** the source has never completed an incremental
  load; the next run starts from the epoch and loads full history once.

## Onboard a new source

1. Confirm the contract with the source owner: primary key, watermark
   column and its monotonicity, expected schema, schema policy
   (STRICT unless the source adds fields routinely), and delete behaviour.
2. Add one entry to `config/sources.json`. No code change.
3. Run the engine with `source_filter` set to the new source only.
4. Verify: run log shows SUCCESS, `schema_registry` has version 1,
   `ingestion_watermark` has a row (incremental sources).
5. Run `05_audit_reconciliation` and confirm PASS for the new source
   before adding it to the regular schedule.

## Backfill a window

1. Decide the window start. Corrections being replayed must carry watermark
   values inside the window, or the filter will not see them.
2. Use `04_watermarks_and_restart`: set `source_name`, edit
   `BACKFILL_FROM`, set `confirm` to `true`, run the backfill cell.
3. Re-run the engine with `source_filter` set to that source.
4. Run `05_audit_reconciliation`. Bronze counts must still match source
   keys exactly — the MERGE makes the replay idempotent, so a count change
   means something else is wrong; investigate before proceeding.

## Reconciliation FAIL

- **Bronze rows greater than source keys:** the source likely hard-deleted
  rows (not propagated by design) or keys changed upstream. Compare key
  sets to identify the orphans before deciding on a cleanup.
- **Bronze rows fewer than source keys:** ingestion is behind or a load
  failed. Check the run log and watermark; retry the source.
- **Latest run not SUCCESS:** the log check fails even if counts match.
  Resolve the failed run first; counts matching by luck is not health.
