# PR #45 — Final acceptance record

## Confirmation source and reviewed baseline

On 2026-12-10, the Project Owner explicitly supplied the seven human
confirmations below in the instruction "PR #45 — Final Acceptance and
Documentation Commit". This record attributes the confirmations to that
Project Owner instruction; it does not claim independently received messages
or GitHub approvals from Khang, Kien or Nguyen.

The independently reviewed implementation baseline is
`7d0a3c53ee986f3f2ffde79c38805a137f727c66` (technical verdict: GO WITH
CONDITIONS; no new confirmed technical blockers). The finalization delta
changes documentation only and does not reopen implementation review.

| Decision | Owner named in confirmation | Accepted decision | Status |
|---|---|---|---|
| D1 | Khang | Exclude conflicting rides from `silver.trips`; preserve them in the conflict audit table | ACCEPTED — Project Owner confirmation |
| D2 | Khang | Define `row_number` as a logical record after the header using Bronze's Spark reader (option A; blank lines ignored) | ACCEPTED — Project Owner confirmation |
| D3 | Khang | Preserve abnormal trips and flag them with `trip_validity` instead of deleting them | ACCEPTED — Project Owner confirmation |
| D4 | Khang | Use NULL DST status when the timestamp cannot be parsed | ACCEPTED — Project Owner confirmation |
| D5 | Khang | Accept the current Silver schema and column names | ACCEPTED — Project Owner confirmation |
| I1 | Kien | Accept integration superseding the content of `2bf7f61` and `6492895` while preserving their Git history and executor-side CSV processing | ACCEPTED — Project Owner confirmation |
| D6 | Nguyen and Kien | Accept audit-first/Silver-second publication and the sequential consumer contract: one writer, no overlapping downstream batch reader, downstream only after Silver exit 0 AND COMPLETE status exit 0 | ACCEPTED — Project Owner confirmation |

These seven decisions do not accept unrelated pending contracts. In
particular, the existing provenance-retention/reload policy entry in
`docs/contracts.md` is not independently promoted to accepted by D2.

## Authorization and remaining operational decisions

- Documentation commit, safe push to the existing PR #45 branch, and PR
  description update are explicitly authorized by the Project Owner.
- **Merge is NOT authorized.** No GitHub APPROVED review is implied by this
  record. The Project Owner retains the merge decision.
- The legacy development table preservation/rename/migration decision remains
  **PENDING**, separately from source merge readiness. Inspect both Silver and
  audit schemas before an authorized dev rerun. No ALTER, DROP, rename or
  migration is authorized here.
- Other pending contracts, including station mapping and Gold formulas, are
  unchanged. BAT-12, dbt and Airflow implementation remain outside this PR.

## Separate known nightly baseline failure

- Existing run: [48225063187](https://github.com/NguyenTran2312/Citibike/actions/runs/48225063187).
- Main baseline: `f21423d3ac0d8a4a2e56202da5f78038d9216d60` (`f21423d`).
- The Streaming quarantine/recovery test
  `test_5_bad_message_is_quarantined_and_consumer_keeps_going` failed while
  reading Kafka watermark offsets with `_DESTROY_BROKER`.
- The root cause remains **unconfirmed**. No evidence attributes this failure
  to PR #45. This is a baseline failure, not a passing integration result for
  the PR head.
- Record and track it separately. Investigation or remediation of Streaming
  is outside this PR's acceptance-preparation scope; no workflow was rerun as
  part of this documentation change.

## Verification limits retained

Hosted CI on the reviewed baseline passed 173 unit, 58 Streaming and 86 Batch
tests (317 total, zero skips; run 48284975727). The independent merge review
also reran targeted Spark/Iceberg schema/publication tests. Those are historical
results for the reviewed implementation; final-head hosted CI must be checked
after the documentation commit is pushed.

The prior 42-check real-stack E2E predates P2; no full post-P2 E2E or
35-million-row workload verification is claimed. The known nightly incident
above is separate, unresolved and outside this finalization. Development data,
volumes, PR #46 and other worktrees are not changed.
