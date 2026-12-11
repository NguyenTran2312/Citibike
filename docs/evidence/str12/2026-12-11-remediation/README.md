# STR-12 — independently accepted remediation and finalization

Focused independent re-review: **GO for commit and PR creation**, no blocking findings or material regression. F1/F2 resolved; F3 resolved for fresh executions. Hosted exact candidate **PENDING**; merge and Issue#14 closure await hosted acceptance and Project Owner authorization. No further comprehensive review is required unless material executable behavior changes.

## Accepted evidence and independent checks

| Evidence | Result | Attribution |
|---|---|---|
| Fresh unit execution | 205 PASS, zero failures/errors/skips | Implementer execution; logs/source provenance inspected |
| Fresh real-stack acceptance | 2 methods PASS, four genuine post-commit faults/replays plus four-query downtime recovery | Implementer execution; independent reviewer inspected retained evidence, did not rerun real-stack |
| Relevant oracle/replay/provenance unit tests | 23 PASS | Independently executed; overlap with205, not additive |
| Corruption controls | 60 reject | Independently executed;14 original+10 Bronze+8 lineage+4 no-op+24 checkpoint |
| Positive original/fresh captures | 12+12 reconcile | Independently executed against recorded captures |
| Batch17 / checkpoint transitions | Four-case positive;4 genuine transitions supported | Offline checks independently executed; crash executions inspected |
| Final curation validation | PASS | Proportionate offline/unit/static/integrity checks; no new local real-stack run |

Fresh distinct total is **207**, not207+23 or historical261. [Focused review](focused-review.json), [independent check output](focused-review-controls.json), [final local validation](final-local-validation.json), [validation log](final-local-validation.txt).

F1 expected Bronze station_id/poll_id/collected_at and error class come from fixture inputs/producer receipts; diagnostics use semantic invariants. Kafka/raw/validity checks remain. Silver.bronze_ingested_at matches the Bronze occurrence independently selected from receipts, without a fabricated fixed processing clock. Complete Information expectations include optional nulls and nested URIs. F2 requires the same path/query ID and exact pending batch/source boundary, a valid commit marker and no remaining pending state; reading unchanged sink rows alone cannot pass. F3 records execution-time HEAD/branch/dirty status, before/after hashes, commands, UTC/wall/monotonic timing, images/project, exits and test results. Pre/post execution source maps are retained for counted fresh tests.

Red evidence:10 corruptions and4 no-op restarts were incorrectly accepted before fixes; clean regression red ran9 tests with42 assertion failures/0 errors. [Baseline controls](controls/baseline-controls.json), [clean red log](controls/red-regression.txt), [green controls](controls/controls-green.json). Earlier collection setup errors remain in the archive and are not counted as the clean red run.

## Genuine post-commit crash/replay

| Case | Derived batch | Crash exit | Commit marker | Rows | Snapshots |
|---|---:|---:|---|---|---|
| Status Bronze | 0 | 137 | absent→present | 3→3 | 1→1 |
| Information Bronze | 0 | 137 | absent→present | 3→3 | 1→1 |
| Status Silver | 0 | 137 | absent→present | 3→3 | 1→2 |
| Information Silver | 0 | 137 | absent→present | 3→3 | 1→2 |

Each sink commit precedes genuine SIGKILL; same checkpoint/query ID/source boundary is retained and the exact batch completes. Batch IDs are derived, not hardcoded; batch17 controls pass. [Transition summary](post-commit/transition-summary.json), [commit/crash markers](post-commit/driver-faults.json), identity/ownership/producer journal and every `*-uncommitted.json`, `*-committed-before-restart.json`, `*-after-replay.json` are retained. Bronze boundary is Kafka topic/partition end offsets; Silver boundary is Iceberg snapshot/position/scan_all_files. Bronze creates no extra snapshot; Silver MERGE may create another snapshot while preserving every persisted row.

## Four-query recovery and execution provenance

[Before crash](four-query/before-crash.json), [SIGKILL](four-query/crash.json), [producer journal](four-query/produced.json), [downtime offsets](four-query/during-downtime-offsets.json), [after recovery](four-query/after-recovery.json), [reconciliation](four-query/after-reconciliation.json). Both feeds recover107 Bronze rows =103 Silver observations+2 valid duplicate occurrences+2 invalid occurrences; invalid events stay in Bronze and are filtered from Silver. All four query IDs persist and offsets/commits advance.

The fresh acceptance command ran from2026-12-11T08:34:27.104419Z to09:03:51.175150Z: actual wall1764.071s; unittest1763.364s. [Exact command/results](provenance/real-stack/execution.json), [counted log](provenance/real-stack/output.txt), [before hashes/images](provenance/real-stack/source-before.json), [after hashes/images](provenance/real-stack/source-after.json). Unit execution has the same four records under `provenance/unit/`. Source/HEAD/status maps were unchanged during each execution. Historical source fingerprints were created at finalization, not execution time; historical~14h44m interruption and4005.036s limitation remain in [historical timing](../2026-12-10/timing.json).

The new isolated project `citibike-str12-remediation-20261211-itest` used real Kafka/MinIO/Iceberg REST/Spark. Fault jobs local[*]; four-query local[2]/shuffle2/trigger2s. Project is stopped; volumes/topics/tables/checkpoints preserved. [Versions](environment/versions.txt). Production code/configuration, Batch/dbt/Airflow and unrelated infrastructure were unchanged. Guarantees assume one writer/table/checkpoint and sufficient source/snapshot retention; no cross-sink transaction, global exactly-once, automatic failover or multi-host HA.

## Safe retention and integrity

Original evidence149 files/2,870,847 bytes. Reviewer plan retains76 original files (~2,016,470 bytes before metadata updates), archives73 (~854,377 bytes); no exceptions. Additional compact acceptance/retention/final-validation metadata is now included. All166 original candidate files and focused review originals were sealed byte-exact in [supplemental archive receipt](supplemental-archive-receipt.json) before curation. SHA-256 `f59fb9d64fe825b02917c3ce486e6fdad4870e7e3adf6484ce10ff75a8112972`; ZIP readability and every member hash PASS. The10 files without prior exact archived copies are explicitly listed there. Both original raw archives remain unchanged, with hashes/readability in the same receipt.

[Retention inventory](retention.json) maps all149 original paths/hashes to archive members.17 historical fixture paths required by executable tests remain untouched. Counted logs, primary checkpoint/source/commit/sink captures and every Issue#14 criterion remain covered. Original execution snapshots and original manifests are preserved in the archive; execution-time maps retained in Git were not rewritten. Current [manifest](manifest.json), [file inventory](files-changed.json), [source fingerprints](source-files.json), [candidate metadata](candidate.json) describe the curated candidate. Git staging preserves exact evidence bytes and verifies staged blob hashes against these manifests.

## CI and handover

Dedicated workflow still collects9 recovery tests (7 legacy+2 acceptance), command bound6240s/104min, step105min, job130min. Pip3+provisioning12+test105+diagnostics3+upload4=127min, with roughly3min for checkout/setup. Historical reported~93.6min is a planning signal, not a verified continuous-wall benchmark or a hosted speed guarantee; headroom remains limited. Tests, assertions and skip guards are unchanged. Hosted artifacts distinguish actual checkout/GITHUB_SHA, PR head/base and synthetic merge SHA.

Historical7 recovery/58 Streaming Spark/5 PG suites were not rerun locally after curation: executable fingerprints remain unchanged and affected unit/offline gates validate retained fixtures. Original189 unit/2 acceptance remain historical. Hosted PR checks will provide new exact-candidate results; never substitute an unrelated historical Actions run. [Handover](../../../str12-handover.md), [acceptance matrix](../../../str12-acceptance-matrix.md), [PR draft](../../../str12-pr-draft.md).

Staged source/docs whitespace checks pass. Seven existing unittest progress-line spaces in three byte-exact evidence logs are preserved and verified against focused-review hashes; CRLF is recognized as a line ending. These documentary exceptions do not alter or suppress executable test failures.
