# STR-12 — historical execution evidence, session 2026-12-10

This is the historical evidence boundary, finalized on 2026-12-11. The independently accepted remediated candidate and current state are in [remediation evidence](../2026-12-11-remediation/README.md). Historical automated acceptance had confirmed F1/F2 defects; its genuine crash executions remain supported, but these results do not establish the remediated gate or hosted acceptance.

| Historical suite | Passed | Failed/errors/skipped | Unittest-reported seconds |
|---|---:|---:|---:|
| Python unit | 189 | 0 | 8.462 |
| Streaming Spark/contract | 58 | 0 | 187.712 |
| Legacy real-stack recovery | 7 | 0 | 4005.036 |
| Original two acceptance methods | 2 | 0 | 1609.071 |
| PostgreSQL/Kafka recovery | 5 | 0 | 82.442 |

Historical total261 is not added to fresh207 or independent23; mutation controls are not unittest methods. Counted legacy/Streaming/PG logs remain in [existing-recovery.txt](existing-recovery.txt), [baseline-streaming-network.txt](baseline-streaming-network.txt), [postgres-recovery.txt](postgres-recovery.txt). The historical unit189 and acceptance2 logs remain byte-exact in the supplemental archive, members `candidate/docs/evidence/str12/2026-12-10/final-unit.txt` and `acceptance-recovery.txt` under the same directory.

## Original set and curated Git set

The original63 historical files are fully preserved in the [supplemental archive](../2026-12-11-remediation/supplemental-archive-receipt.json). Git now contains the reviewer's retained subset; [retention decisions](../2026-12-11-remediation/retention.json) list every original path/hash and its archived member. Both original raw archives remain unchanged and readable. Original README, inventories and manifests are also preserved byte-exact in that archive before metadata updates.

The17 runtime fixture paths used by review regression tests stay at their original paths: [four-query identity](four-query/identity.json), [producer journal](four-query/produced.json), [recovered rows](four-query/after-recovery.json), plus `post-commit/identity.json`, `produced.json` and each feed/layer's before-restart, after-replay and uncommitted capture. No executable test dependency was moved. Primary fresh proof for every acceptance criterion is retained in remediation; historical maintenance/MinIO/expiry scenarios retain their counted logs and full raw archive.

[candidate.json](candidate.json) and [source-files.json](source-files.json) describe the original historical candidate and its finalization fingerprints. They are not execution-time source provenance and were not rewritten to resemble the remediated source. Current inventories/manifests explicitly cover the curated Git set: [files-changed.json](files-changed.json), [manifest.json](manifest.json). Full original inventories and manifests can be recovered from the supplemental archive.

## Timing and operational limits

[timing.json](timing.json) preserves the unexplained53058.4s (~14h44m) gap between helper log writes. Historical4005.036s is a unittest duration, not a verified continuous wall-clock benchmark. The cause of the interruption is not established.

Original execution used real Kafka3.9.1, Spark3.5.6/Python3.8.10/Java11.0.27, Iceberg1.9.2 and isolated MinIO. Unit/PG used Python3.11.18; WSL orchestration Python3.14.4. Legacy/fault jobs used local[*]; four-query local[2], shuffle2, trigger2s. Original environment files are in the archive. Earlier cleanup-FK traceback and anonymous-volume preflight rejection were observed in chat but their full logs were overwritten on retry; this historical limitation remains.

Single writer/table/checkpoint, Kafka and snapshot retention assumptions remain. No global exactly-once, cross-sink atomicity, automatic failover or multi-host HA claim. Original isolated projects are stopped and volumes preserved. [Original raw archive receipt](archive-receipt.json); [handover](../../../str12-handover.md). Hosted exact candidate remains PENDING until its actual Actions run is inspected.

Staged source/docs whitespace checks pass. Seven existing unittest progress-line spaces in three byte-exact evidence logs are preserved and verified against focused-review hashes; CRLF is recognized as a line ending. These documentary exceptions do not alter or suppress executable test failures.
