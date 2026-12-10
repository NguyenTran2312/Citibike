# PR draft — BAT-12

**Title:** `test(batch): complete BAT-12 Silver Trips data quality acceptance`

Refs #26. Repository Batch integration precedent (#43) uses `Refs`; issue closure
remains an owner decision. This PR does not manually close the issue.

## Scope

Bổ sung bảy Spark/Iceberg acceptance tests và independent fixture oracle để kiểm
chứng uniqueness, conflicting duplicates, DST, exact-input Bronze→Silver reruns và
source reconciliation. Oracle kiểm tra mọi source occurrence và tuple audit
`(ride_id, record_hash, source_month, source_file, row_number)`.

Silver E2E capture pinned publication snapshots, so mọi business column qua rerun
và actual SIGKILL recovery, kiểm tra refused-run snapshot preservation và Trino
readiness. Host Python wrapper re-enters repository root để xử lý stale WSL cwd.
Production code, schema, dependencies và downstream interfaces giữ nguyên.

## Acceptance criteria

| # | Criterion | Evidence | Status |
|---|---|---|---|
| 1 | Uniqueness | Final Batch tests + independent controls | PASS |
| 2 | Identifiers và NULL policy | Final Batch tests + independent controls | PASS |
| 3 | Exact duplicates và legitimate trips | Final Batch tests + independent controls | PASS |
| 4 | Conflicts và audit | Final Batch tests + independent controls | PASS |
| 5 | Timezone/DST/duration | Final Batch tests + independent controls | PASS |
| 6 | Rerun idempotency | Final Batch tests + independent controls | PASS |
| 7 | Reconciliation | Final Batch tests + independent controls | PASS |
| 8 | Publication/recovery/refusal | Original and independent real-stack E2E | PASS |
| 9 | Downstream readiness | Original and independent real-stack E2E | PASS |

## Validation và independent verdict

| Suite | Implementation run | Independent reproduced run |
|---|---:|---:|
| Python | 182 pass | 182 pass |
| Spark/Iceberg Batch | 93 pass | 93 pass |
| Streaming Spark | 58 pass | 58 pass |
| Fresh isolated Silver E2E | 49 checks pass | 49 checks pass |

Zero failures/errors/skips. Independent verdict **GO for commit and PR integration**;
no P0–P2 hoặc acceptance-blocking findings. All ten adversarial corruptions detected;
nine criteria pass; 247 reviewed fingerprints/Git state unchanged during review.
Hosted CI on pushed SHA and Project Owner approval remain separate gates.

## Evidence curation (P3)

Preserved all 101 original files / 2,881,591 bytes in a durable local ZIP outside
Git. ZIP CRC and every member SHA-256 verified before removing 66 redundant files.
Retained the recommended 35 original evidence files (425,280 bytes before metadata
updates); regenerated metadata, references and manifest. Historical raw results/logs
were not rewritten. Archive SHA-256: `f5a03459fa5240eb43fb0431f35652e71d3333537159bcb0abd77118a13f1d14`.

- Evidence: `docs/evidence/bat12/2026-12-10/README.md`.
- Independent acceptance/provenance: `docs/bat12-independent-acceptance.md`.
- Portable commands and Gold/Airflow handover: `docs/bat12-handover.md`.

Finalization is evidence/docs-only relative to the independently accepted executable
candidate; source/test fingerprints are unchanged. Full real-stack matrix was not
unnecessarily rerun. Proportionate integrity, reference, static and diff checks apply.

## Downstream contract and limitations

One Silver writer; no overlapping downstream batch reader. Start downstream only
after **Silver exit 0 AND status exit 0 (COMPLETE)**. PARTIAL/UNKNOWN require recovery;
an old COMPLETE publication does not override a failed new run. No cross-table
atomicity for live readers during publication.

Full-table overwrite, conflict collection on driver and retained source provenance
requirements remain. Full-scale #28, 35M-row/Jan–Oct acceptance, legacy dev migration,
dbt and Airflow are outside this PR. No dev tables/volumes changed. No merge performed.
