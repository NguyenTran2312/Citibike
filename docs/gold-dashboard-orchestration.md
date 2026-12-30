# Historical Gold dashboard and batch orchestration

Implementation extension from `c117766c2caebbdd1103c1b2549e8ae090e049d6`.
The design is in [the approved spec](superpowers/specs/2026-12-28-capstone-completion.md).
Implementation does not authorize deployment, data migration, commit, push or merge.

## Historical dashboard

`citibike-historical` now reads `iceberg.gold.station_hourly_metrics`. The eight
panels cover eligible START, eligible END, hour of day (00–23), weekday (Mon–Sun),
Top 10 START, Top 10 END, peak hours at the Top 10 stations and station demand. The datasource default schema is Gold.
Live dashboard and PostgreSQL datasource are unchanged.

Counts retain D1: `OK`/`UNCERTAIN` trips, with the corresponding endpoint's DST
status `OK`. START/END populations can differ. Do not add them as a trip total.
NULL station remains in totals/trends/demand; Top 10 and peak hours exclude NULL. Demand keeps
START and END separate. No approximate distinct or history join is used.

The peak-hour table has one row per station and one column per hour. Cells are the
share of that station's own endpoints, not counts, so stations of different size
compare directly; the colour scale is fixed at 0–20% for every cell.

Date and station filters apply to every panel. Direction affects only the two
trend panels and the peak-hour table; fixed START/END panels say which direction they count. The station
selector uses prefixed raw IDs (`id:<Trip ID>`; `null:` for NULL), labels include
the ID, and All is a separate value. This preserves raw string identity, including
unmatched IDs, apostrophes and duplicate current names. Optional labels join only
the unique raw-Trip-ID bridge, with raw ID fallback. Names are current labels,
not as-of history.

Grafana timezone is `America/New_York`. Epoch picker boundaries are converted to
New York local timestamps in Trino; local **hourly bucket starts** are selected
in `[from,to)`. Choose full local hours for exact count reconciliation. A range
00:30–01:00 excludes bucket 00; this is not minute-level filtering of Silver.
Default range is Jan 1 00:00 inclusive through Dec 1 00:00 exclusive, New York
(`2026-01-01T05:00:00Z` to `2026-12-01T05:00:00Z`). Endpoint event date, not archive
month, determines inclusion. Empty hours/weekdays display zero.

Trino plugin 1.5.2 reads `rawSQL`, numeric table format `1`, and query variable
objects with `__text`/`__value` columns. Production plugin installation is still
managed by the existing infrastructure. Recheck compatibility if that version changes.

## Nine-task orchestration

```text
validate_parameters → check_infrastructure → download_trip_history → spark_bronze
  → spark_silver → verify_silver_publication → check_trino_readiness
  → dbt_gold_and_quality → pipeline_summary
```

Summary additionally depends directly on all eight producers (`ALL_DONE`) and
fails if any producer is failed, skipped, cleared or stale. The DAG stays manual,
paused on creation, one active run/task, using the single-slot `citibike_batch` pool.
DagRun config remains only `{ "month": "2026-01" }` through `2026-12`.

The new task invokes fixed alias `gold-build` through the existing launcher and
single-writer lock. It requires resource admission and the exact AIR-02 DAG/task.
Only the opt-in batch Compose overlay changes dbt's entrypoint to Python; the
base Compose dbt CLI remains unchanged. The fixed adapter invokes the PR63
guarded station mapping wrapper with **full `dbt build`**, fixed project/profiles,
fresh container-local target/log paths and no selector supplied by DagRun input.
Archived GBFS proof and the existing snapshot/model prehooks remain mandatory.

Before and after building, actual Bronze/Silver/audit refs, schemas and Silver
publication marks must still match COMPLETE, the current Bronze receipt and the
current Trino readiness result. The fresh dbt manifest/run-results must share an
invocation and cover all required models, snapshot, data tests and unit tests.
Debug/no-op, omitted/duplicate/skipped/error nodes and unexpected WARNs fail.
D3 overlap and D4 match-rate WARNs remain allowed; 95% is unchanged.

The compact Gold receipt (<16 KiB) binds the execution UUID, Silver run and input
snapshots, actual four output snapshots, invocation and test statuses. Full station
inventory/proof is not put in XCom. The launcher rejects exit zero without exactly
one valid matching receipt; current TaskInstance lineage and admission transport
are validated again before returning and by summary/status.

The four dbt outputs are all in the target schema `gold`:
`station_hourly_metrics`, `station_id_bridge_current`,
`gbfs_station_information_current`, `station_mapping_snapshot`.

## Publication and consumer boundary

Silver's audit/trips commits remain sequential. Gold's dbt materializations and
snapshot are also sequential, not a multi-table transaction. A failed Gold build
can leave some new Gold tables visible. No Gold COMPLETE marker or atomic view
switch is added by this extension.

`station_hourly_metrics` is a full rebuild that runs one query per local month and
direction (`models/dbt/macros/table_by_month.sql`), because one GROUP BY over many
months, or over both directions of a busy month, exceeds Trino's 512 MB per-node
limit. The model also sets `task_concurrency`, `max_drivers_per_task` and
`initial_splits_per_node` for its own queries: every query scans all Silver files,
and each parallel reader holds a large Parquet row group in memory. Months follow
`trip_date`, the endpoint's own date, not the archive month. All months go to
`station_hourly_metrics__dbt_tmp`, which replaces the published table only after the
last one. A failure keeps the old table, and the next build drops the leftover. Its
grain test also runs per month.

Measured 2026-12-29 with synthetic trips at the real Jan–Oct monthly counts
(40.2 million): the one-query build failed on the limit. The monthly build passed
34/34 dbt nodes in 93 s; its largest insert used 358 MB. The largest query of the
whole build was the `station_id_bridge_current_keeps_all_ids` test at 395 MB. This
is Gold memory evidence only, not Spark, disk or real Jan–Oct acceptance.

Measured 2026-12-30 with real January–November trips (43,961,075 Silver rows in 8
files of about 425 MB): the query with both directions failed on the limit at
2026-03. One direction per query built the table in 120 s with a largest query of
238 MB, wrote 18,177,283 rows, reconciled with Silver, and matched the previous
January–February result exactly.

Use one Silver/Gold writer at a time. Downstream runs only after current Silver
COMPLETE **and** successful `dbt_gold_and_quality` **and** current-lineage
`pipeline_summary`/`air02_tasks.py status` PASS. Keep downstream consumers and
Historical dashboard refreshes quiescent while a batch rebuild runs, and withhold
demo/consumer access after failure until a full successful rerun. Grafana cannot
enforce the Airflow gate itself; refresh is off by default, but an operator can
still open it manually. This is the accepted sequential boundary, not continuous
availability or a guarantee for arbitrary concurrent manual queries.

Never repair a partial build by declaring success manually. Retain failed run
evidence, resolve the cause, refresh admission and rerun through the launcher.
Do not drop development history or migrate legacy tables as a recovery shortcut.

## Resource admission and verification boundaries

The deployment resource identity now includes dbt image/config/mounts. Regenerate
attestations; older reports are not acceptance for this extension. Provide a separate
`stage_demands.dbt_gold_and_quality` peak budget across the same actual backing
domains. Gold admission independently reads all current Silver `source_month`
values, requires the report to cover that union plus the requested month, and
retains freshness/quota/reserve/dispatch guards. Budget Gold rebuilds over the full
union, not just the new archive month; include dbt artifacts, Trino query/output
work, mapping/history and retained Iceberg files in measured peak demand.

Old AIR-02 eight-task Gate A/B/R/C evidence remains historical evidence for the
unchanged Core; it is not a nine-task Gold execution. The old eight-task fixture/
cleanup/evidence harnesses are version-specific and must not be used to certify
or mutate a nine-task run. Current production status uses the new registry and
rejects old eight-task summaries. No old evidence is relabelled.

Local evidence: `D:/Citibike/capstone-completion-20261228/` (operator-local).
Real Trino/Iceberg panel SQL, Grafana provisioning/backend and guarded Gold build/
refusal/DQ controls use tiny owned synthetic fixtures. Unit/real-Airflow graph,
wrapper and SQLite metadata checks are separate evidence, not a full scheduler run.
Browser rendering/template interaction and a fresh nine-task scheduler/pilot run
remain acceptance gates. There is no hosted CI run for these uncommitted bytes.

Full NYC Jan–Oct remains NOT RUN until physical admission and measured peak/pilot
evidence are sufficient. Docker/WSL sparse-disk virtual free space is not physical
capacity. No dev tables, catalogs, checkpoints or volumes are used as scratch.
Full-scale reconciliation/demo and human team acceptance remain pending.

## Reproducible checks

Run `python -m unittest discover -s tests/unit` in the project Python 3.11 image.
Run `tests/airflow` in pinned Airflow 2.10.5 with launcher on PYTHONPATH and a fresh
owned `/tmp` SQLite database, `UNIT_TEST_MODE=True`, `SequentialExecutor`.
The real query check is `tests/integration/gold_dashboard_check.py`; it requires
`CITIBIKE_GOLD_FIXTURE=owned-empty-catalog` and refuses an existing Gold schema.
Run it only against a dedicated empty Trino/Iceberg catalog, never development.
It creates synthetic Gold fixture tables and exercises the actual committed panel
SQL: NULL/unmatched IDs, labels, quotes, directions, hour/weekday zeros, date/hour/
DST edges, and a non-New-York session zone.
