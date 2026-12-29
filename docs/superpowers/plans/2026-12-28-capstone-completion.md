# Gold dashboard and orchestration implementation

Spec: docs/superpowers/specs/2026-12-28-capstone-completion.md (approved).

Global constraints: worktree only; preserve all development data/services; no commit,
push, merge or migration. No new subagents per approved design. Full Jan–Oct only
after physical resource admission. Existing Core evidence remains valid.

### Task 1: Gold Historical dashboard

Interfaces: Gold hourly station/date/hour/direction/count and unique current bridge;
Grafana Trino 1.5.2 rawSQL, numeric format, query variables.

1. Replace obsolete Silver boundary tests with required seven-panel/Gold/filter tests.
2. Run tests: Expected RED against legacy dashboard.
3. Implement Gold-only queries, NY bucket boundaries, station and trend direction controls.
4. Run tests: Expected GREEN. Run actual panel SQL against Trino fixtures, including
NULL/unmatched stations, duplicate labels, range edges and different directions.
5. Verify actual Grafana provisioning/interpolation/rendering and document semantics.

Completion: targeted unit tests and real query checks pass, limitations recorded.
No commit (explicit user boundary).

### Task 2: Guarded dbt/Gold orchestration

Interfaces: current AIR-02 execution envelopes/launcher admission; Silver COMPLETE
and Trino readiness; PR63 guarded station mapping dbt build; Gold result receipt.

1. Add failing tests for ninth task, lineage, stale upstream and nonzero/refusal.
2. Run targeted tests: Expected RED.
3. Add fixed allowlisted Gold job, guarded adapter, compact receipt and result checks.
4. Extend whole-union resource admission and final summary. Preserve existing guards.
5. Run affected tests: Expected GREEN; isolated runtime success/failure and stale controls.

Completion: ninth task cannot pass on no-op/debug/refusal/stale or incomplete input;
existing affected tests pass; fresh runtime evidence remains distinct from old AIR-02.
No commit.

### Task 3: Verification, resource admission and handoff

Interfaces: task 1 Gold queries consume task 2 build outputs. Full current dataset
union is the resource budget, not merely DagRun month.

1. Run affected cross-regression, inspect diff and self-review (approved no subagents).
2. Inventory actual physical backing free space and memory. Expected full run BLOCKED
unless measured pilot and complete peak budget prove capacity. Never use virtual df as physical.
3. Preserve patch including untracked files, candidate identity, tests and runtime evidence.
4. Report implemented/verified/blocked separately, with no invented human acceptance.

Review focus: NY hour/weekday; NULL buckets; bridge multiplicity; SQL variable quoting;
upstream retry/clear/stale; dbt test failure; raw proof refusal; real physical budget.
