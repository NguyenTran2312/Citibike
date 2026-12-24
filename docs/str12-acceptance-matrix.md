# STR-12 acceptance criteria matrix — remediation 2026-12-11

Current verdict: **independent GO for commit and PR creation**, hosted **PENDING**; no official Issue #14 completion. Contracts: `docs/contracts.md` 1.4/1.5/1.8 and 2.3.4/2.4. Fresh and historical results are explicitly separate.

| Requirement / finding | Gate and evidence | Verification state |
|---|---|---|
| F1 complete independent Bronze oracle | Raw fixture + producer receipts determine station_id/poll_id/collected_at, diagnostics/class, Kafka/raw/validity; Silver ingestion lineage linked to independently selected Bronze occurrence | Fresh PASS: 10 Bronze + 8 lineage mutations reject, 14 old controls reject, 12 original captures accepted, both fresh feeds accepted |
| F2 post-commit replay completes | Genuine synchronous commit/SIGKILL; exact pending offset/no commit before; same path/ID/source boundary and exact batch commit after; persisted rows unchanged; Bronze snapshots unchanged, Silver extra snapshot allowed | Fresh PASS: four real cases; four no-ops and 24 checkpoint corruptions reject; dynamic batch17 positive |
| F3 execution-time source provenance | HEAD/branch/dirty status, before/after SHA-256, commands/UTC/wall duration/images/project/exit/results | Fresh PASS: unit/provisioning/offline/static/real-stack; historical not retroactively proven |
| 100 initial messages per feed | Four-query initial full rows and fixture oracle | Fresh PASS |
| Four independent persistent checkpoints and downtime offsets | SIGKILL/restart, same four query IDs; planned/committed offsets advance; complete delivery journal | Fresh PASS |
| Repeated input, older/newer polls, changed same-key payload and invalid rows | Per feed107 Bronze,103 Silver,2 valid duplicates removed,2 invalid filtered; full content/lineage | Fresh PASS |
| Pending work interrupted before/during write | Legacy test3; same executable production/test implementation retained | Historical PASS; not rerun in targeted remediation |
| Completed checkpoint skips work | Legacy test4 | Historical PASS; not rerun |
| MinIO pause/failure then restart recovery | Legacy test5; operator restart allowed | Historical PASS; no automatic liveness claim; not rerun |
| Snapshot expiry/rebuild and post-maintenance replay | Legacy tests6/7 | Historical PASS; not rerun; native-sink migration/millisecond-collision case remains untested |
| PostgreSQL latest-state regression | Original five Kafka/PostgreSQL tests; accepted consumer/alert policies unchanged | Historical PASS; related boundary outside remediation; not rerun |
| Streaming Spark/contract regression | Original58 tests; production code unchanged | Historical PASS; not rerun |
| CI path/discovery/no-skips/artifacts | Dedicated workflow, actual tested SHA + PR head/merge provenance, bounded command and diagnostic budget | Static PASS; 9 recovery tests collected; hosted exact candidate PENDING |
| Cross-sink atomicity / multi-host HA | Outside accepted scope, no common transaction | NOT APPLICABLE |

Fresh distinct unittest count: **207 (205 unit + 2 acceptance)**, zero failures/errors/skips. Historical261 is not a fresh total. Independent review NO-GO of old automated gates is retained. [Remediation report, commands, controls and transitions](evidence/str12/2026-12-11-remediation/README.md); [immutable historical evidence](evidence/str12/2026-12-10/README.md).

Focused re-review independently executed23 overlapping unit tests,60 controls and12+12 capture reconciliations; inspected genuine runtime crash/provenance evidence without rerunning real-stack. No blocking findings/material regression. Final curation validation: **PASS**.17 fixture paths preserved;76 original Git evidence files retained,73 archived after verified supplemental sealing. No further comprehensive review unless material executable behavior changes. Merge and Issue#14 closure remain owner gates after hosted checks.
