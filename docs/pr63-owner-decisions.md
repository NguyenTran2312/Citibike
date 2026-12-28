# PR #63 — Owner decisions and acceptance boundary

Project Owner explicitly confirmed on 2026-12-28 in the project conversation:

> Chốt D1–D4 theo đề xuất. F1 phải được xử lý và kiểm chứng trước nghiệm thu.

This records the Project Owner's confirmation, not separately collected GitHub
approvals/messages from Kien, Khang or Quan. IDs below are scoped to PR #63.

| Decision | Status | Accepted meaning |
|---|---|---|
| D1 — Gold | ACCEPTED | Count eligible START/END separately in New York local time. Trip validity must be OK/UNCERTAIN and that endpoint's timezone status OK. Exclude ENDED_BEFORE_STARTED/UNPARSABLE trips entirely; exclude AMBIGUOUS/NONEXISTENT endpoints. Keep NULL station groups. These are eligible endpoint counts, not all Silver trips; never sum START+END as total trips. |
| D2 — current bridge | ACCEPTED | Textual short_name match after trim, no numeric/fuzzy/geographic inference. Retain unmatched/ambiguous and avoid multiplying trips. Applying current labels to Jan–Oct trips is not verified historical mapping. |
| D3 — observed log | ACCEPTED LIMITATION | Snapshot is an observed-change log, not a guaranteed non-overlapping temporal/as-of bridge. Source/run clock overlap may WARN. Keep one-open-version/positive-interval checks. Do not use history for an ambiguous as-of join. |
| D4 — coverage | ACCEPTED | 95% endpoint match-rate threshold is provisional and WARN-only. Keep unmatched; do not manipulate matching to increase coverage. One month's rate does not certify all months. |

D4 does **not** approve a 90% population ratio as proof of poll completeness.
F1 false removals caused by incomplete ingestion must be fixed and verified before
technical acceptance. D3 does not accept those false removals.

These decisions accept no unrelated pending contracts (GBFS schema, partition
benchmark, HA, provenance retention, legacy development tables or other PRs).
They do not grant merge authorization. Technical acceptance, current-head CI,
real-backend evidence and merge authorization remain separate gates.
