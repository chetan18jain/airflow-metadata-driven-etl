# Airflow Metadata-Driven ETL Framework

A personal portfolio project: a small ETL framework where **tables are
onboarded by configuration, not code**. One Airflow DAG reads
`config/tables.json` and generates a pre-gate -> load -> post-gate task
chain per table; incremental loads use a watermark + Delta `MERGE`.

## How it works

```
config/tables.json                 dags/metadata_etl_dag.py
{ name, source, target,      --->  for each table, generate:
  watermark_column,                  pre_load_gate  (source present, non-empty)
  primary_keys, load_type }          load           (src/incremental_load.py)
                                     post_load_gate (rows, null + duplicate keys)
```

Each table config declares:

| Field              | Meaning |
|--------------------|---------|
| `source_path` / `target_path` | Extract location and Delta target. |
| `load_type`        | `incremental` (watermark + merge) or `full` (overwrite). |
| `watermark_column` | Column compared against the target max to find new/changed rows. |
| `primary_keys`     | Merge keys for the Delta `MERGE`. |
| `min_rows`, `not_null_columns` | Quality-gate expectations. |

## Add a table (config only)

Append an entry to `config/tables.json`, e.g. a `payments` table with
`watermark_column: "updated_at"` and `primary_keys: ["payment_id"]`.
On the next DAG parse, `payments_pre_load_gate >> payments_load >>
payments_post_load_gate` appears automatically. Nothing else changes.

## Incremental load semantics

`src/incremental_load.py`:

1. Reads the target's current `max(watermark_column)` (epoch for a new
   table).
2. Extracts source rows with a greater watermark. Rows whose
   watermark is NULL fail the load instead of being skipped (see
   Operations).
3. `MERGE`s on the primary keys — matched rows update, new rows
   insert. Re-running the same batch is a no-op in effect, so loads
   are **idempotent** and safe to retry from Airflow.

## Run it locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Loader/gates without Airflow (needs source extracts at the paths
# in config/tables.json, CSV with header):
python src/incremental_load.py --config config/tables.json
python src/quality_gates.py   --config config/tables.json --phase post

# With Airflow:
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags
airflow standalone            # then enable the metadata_driven_etl DAG
```

## Design notes

- **Why metadata-driven** — in real estates the same extract -> merge ->
  validate pattern repeats for dozens of tables; config keeps the
  pattern reviewed once and makes onboarding a data change, not a
  code change.
- **Gate placement** — pre-load gates fail fast on missing/empty
  extracts before any Spark load starts; post-load gates verify the
  target actually changed as expected, catching silent empty merges.
- **Failure isolation** — chains are per table and independent; a bad
  `products` extract fails its own chain while `orders` still loads.
- **BashOperator by design** — loads run as `spark-submit` subprocesses
  so the scheduler stays light and the same loader runs unchanged from
  a shell, a DAG, or (with a different operator) ADF/Databricks.

## Operations: reruns, backfills and watermark resets

- **Re-running a failed table** — clear the failed task in the Airflow
  UI (or `airflow tasks clear metadata_driven_etl -t <table>_load`) and
  the chain re-runs from that task. Re-running a load is safe: the
  Delta `MERGE` makes re-applying the same batch a no-op in effect,
  so a retry never duplicates rows.
- **Backfill / reprocess history** — there is no "rewind" flag: the
  watermark is the target's own `max(watermark_column)`, so an
  incremental load can only move forward. To reprocess a table from
  scratch, delete its Delta target (or point the config at a fresh
  `target_path`) and re-run the chain; with no target the loader
  starts at the 1970-01-01 epoch and extracts every source row, and
  the `MERGE` inserts them all. Full-load tables need no reset — they
  overwrite on every run.
- **A load that wrote nothing** — a successful-looking run that moved
  zero rows is caught by the post-load gate, which checks the target
  row count and null keys after the merge. If it trips, check the
  source extract first: an empty or stale extract is the usual cause,
  and the pre-load gate only fails on a *missing* extract, not a stale
  one.
- **Config errors fail at parse time, not mid-run** — the DAG calls
  `validate_tables()` while parsing, so a bad `load_type`, a missing
  `primary_keys` entry or a malformed `tables.json` shows up as a DAG
  import error. Fix the config and the DAG re-parses; no task has
  started by then, so nothing is half-loaded. Validation also rejects
  unknown fields (a typo'd `min_row` would otherwise be silently
  ignored while the gate used its default), duplicate or empty
  `primary_keys` / `not_null_columns` entries, a boolean `min_rows`
  (`true` is an `int` in Python and would silently mean 1), a
  `target_path` equal to `source_path` (a full load would overwrite
  the extract it just read), and two tables sharing one
  `target_path` (the independent chains would overwrite / `MERGE`
  into each other's Delta table and both post-load gates would pass
  on whichever wrote last — the usual cause is a copy-pasted config
  entry that kept the old target).
- **Duplicate primary keys fail the post-load gate** — row-count and
  null checks cannot see them, and a full load overwrites the target
  with whatever the extract held (that path has no dedupe), so a
  duplicated key in the extract used to land silently and only
  surface later, when an incremental `MERGE` matched multiple target
  rows per source key — or never, while downstream counts
  double-counted the key. The gate now groups the target by
  `primary_keys` and fails, naming how many keys are duplicated and
  the worst repeat count, reported together with any row/null
  failures. Repeated NULL keys count as duplicates too (grouping
  puts them in one group), even if `not_null_columns` omits the key.
- **NULL-watermark rows fail the load, they are not skipped** —
  `NULL > watermark` is NULL, not true, so a source row with a NULL
  `updated_at` could never pass the extract filter: it was dropped
  on every run, forever, and the post-load gate could not see it
  because it checks the target for NULLs and the row never arrived
  there. The loader now includes NULL-watermark rows in the extract,
  counts them in one aggregation over the cached extract, and fails
  before the `MERGE` naming the count, so the extract gets fixed
  instead of undated records vanishing while every gate passes.
- **One table at a time** — chains are independent per table, so
  clearing or re-running `orders` never touches `products`; a bad
  extract fails its own chain while the others still load.
- **An unknown `--table` fails, it does not no-op** — both the loader
  and the gates resolve `--table` through `select_tables()` before
  Spark starts. A typo'd or renamed table raises `ConfigError`
  listing the configured names, instead of matching nothing, exiting
  0, and letting Airflow mark a load that never ran as successful
  (with the post-load gate then re-checking yesterday's target).

## Layout

```
config/tables.json           table metadata (the framework input)
dags/metadata_etl_dag.py     DAG generated from the config
src/incremental_load.py      watermark extract + Delta MERGE loader
src/quality_gates.py         pre/post load checks
src/config_validation.py     tables.json contract + table selection
```
