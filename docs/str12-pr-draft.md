# Proposed PR

Title: test(streaming): verify STR-12 recovery, replay and sink integrity

Refs #14. Existing integration precedent PR#47 uses `Refs`; Issue closure remains a Project Owner decision. No merge or manual closure is requested/performed.

## Scope and acceptance

Existing production recovery uses checkpoint-managed source offsets, Bronze Kafka-occurrence anti-join and Silver insert-only MERGE. This candidate preserves production behavior and the seven legacy recovery scenarios, and adds full-content acceptance for both GBFS feeds/all four queries, downtime data and genuine SIGKILL immediately after synchronous sink commit. PostgreSQL test-only IPv4 probes and run-scoped child-before-parent cleanup are inherited reviewed changes; consumer/alert policy is unchanged.

Independent fixture/producer-receipt reconciliation covers materialized Bronze fields, Kafka/raw/validity, diagnostic semantics, full Silver/nested content, source clocks and correct Bronze ingestion lineage. Restart must complete the exact pending batch with unchanged checkpoint path/query ID/source boundary and a valid commit marker, while preserving business rows. Four-query acceptance verifies independent checkpoint ownership and convergence after downtime.

## F1/F2/F3 and independent acceptance

| Finding | Final behavior | Verdict |
|---|---|---|
| F1 Bronze oracle omitted5 fields/ingestion linkage | Input-derived business/diagnostic checks; correct source occurrence's processing clock linkage; nullable Information fixtures | RESOLVED |
| F2 unchanged readable rows allowed no-op restart | Exact pending-batch checkpoint completion, same identity/source boundary, persisted-row/idempotency assertions | RESOLVED |
| F3 fingerprints captured only at finalization | Fresh execution pre/post hashes, HEAD/branch/dirty status, commands/UTC/wall/images/project/exits/results; hosted tested/PR head/base/merge SHA | RESOLVED for fresh runs; historical limitation retained |

Focused independent verdict **GO for commit and PR creation**, no blocking findings/material regression. Independently executed23 relevant unit tests,60 corruption controls,12 original+12 fresh capture reconciliations and nonzero batch17 controls. Genuine crash/replay and provenance were inspected from retained execution evidence; the reviewer did not rerun real-stack. No further comprehensive review unless material executable changes occur.

## Validation — separate attribution

| Run boundary | Results |
|---|---|
| Fresh remediated candidate | 205 unit+2 real-stack acceptance methods=207 PASS;0 failures/errors/skips |
| Independent focused checks | 23 unit PASS (overlap with205),60 controls reject,12+12 captures reconcile; not added to207 |
| Final curation checks | PASS; retained fixture paths/manifests/archive/references, affected offline/unit gates and static checks; no local real-stack rerun |
| Historical only, not rerun locally | 7 legacy recovery,58 Streaming Spark/contract,5 PG/Kafka recovery; executable behavior unchanged |

Red before fix:10 corruptions and4 no-op restarts incorrectly accepted; clean red9 tests/42 assertion failures. Green:14 original+10 Bronze+8 lineage+4 no-op+24 checkpoint mutations reject. Historical261 is not a fresh total; historical4005.036s is not a verified continuous-wall benchmark and the~14h44m log gap remains unexplained.

## Genuine post-commit recovery

| Case | Crash exit | Pending batch | Commit marker | Rows | Snapshots |
|---|---:|---:|---|---|---|
| Status Bronze | 137 | 0 derived | absent→present | 3→3 | 1→1 |
| Information Bronze | 137 | 0 derived | absent→present | 3→3 | 1→1 |
| Status Silver | 137 | 0 derived | absent→present | 3→3 | 1→2 |
| Information Silver | 137 | 0 derived | absent→present | 3→3 | 1→2 |

Same path/query identity/source boundary and exact batch completion in all four. Batch17 positive controls rule out a hardcoded batch0. Bronze replay creates no extra snapshot; Silver MERGE can create a snapshot while preserving full rows.

Four-query recovery: per feed107 Bronze rows,105 valid occurrences →103 Silver observations+2 removed valid duplicates;2 invalid remain Bronze-only. Four query IDs persist and source/checkpoint commits advance. Fresh real-stack wall1764.071s, unittest1763.364s.

## Evidence, provenance and retention

Evidence: `docs/evidence/str12/2026-12-11-remediation/README.md`; immutable historical boundary: `docs/evidence/str12/2026-12-10/README.md`. Focused review summary/outputs, counted test logs, source-before/after image/hash maps, exact checkpoints/source boundaries/commit files and sink rows are retained.

Reviewer retention plan:76 of149 original evidence files retained in Git (~2,016,470 bytes before metadata updates),73 archived (~854,377 bytes); compact finalization metadata added. All166 original candidate files and focused review originals sealed byte-exact in a supplemental ZIP before removal; CRC/readability and member SHA-256 verified. Supplemental SHA-256 `f59fb9d64fe825b02917c3ce486e6fdad4870e7e3adf6484ce10ff75a8112972`. The10 files lacking prior archived exact bytes are listed in its receipt. Both original raw archives unchanged. All17 fixture paths required by tests are preserved. Current manifests/inventories distinguish curated Git files from archived original bytes; execution-time snapshots were not rewritten.

## Hosted CI and limits

Hosted exact candidate **PENDING**. Dedicated STR-12 workflow must execute9 tests (7 legacy+2 acceptance),0 failures/errors/skips and upload artifacts identifying actual checkout/PR head/base/synthetic merge SHA. Command bound6240s, test step105min, job130min preserve diagnostics/upload time; limited runner-variability headroom remains. No tests/assertions/skips weakened. All configured PR checks and artifacts will be inspected on the exact pushed candidate.

Single writer/table/checkpoint and sufficient Kafka/snapshot retention remain required; RF1/single host. MinIO outage can require operator restart. No global exactly-once, cross-sink atomicity, automatic failover or multi-host HA. No production Streaming, Batch/dbt/Airflow, business-contract or unrelated infrastructure changes; dev checkpoints/volumes untouched. Hosted checks and Project Owner approval are separate merge/issue-acceptance gates.

Staged source/docs whitespace checks pass. Seven existing unittest progress-line spaces in three byte-exact evidence logs are preserved and verified against focused-review hashes; CRLF is recognized as a line ending. These documentary exceptions do not alter or suppress executable test failures.
