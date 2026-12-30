# AIR-02 Batch orchestration

Current candidate adds guarded `dbt_gold_and_quality` (nine tasks). See [Gold extension](gold-dashboard-orchestration.md) for its consumer/admission contract and pending verification gates. The dated eight-task acceptance below is historical and does not certify the extension.

Status on 2026-12-22: the Owner has accepted Gates A, B, R and C. Gates B, R and C were accepted with exceptions, listed under [Known limits](#known-limits). This document does not authorize merging or enabling the DAG on the shared stack. AIR-01 source/evidence and Owner-closed D11/D12 remain unchanged.

| Gate | What ran | Runtime source |
|---|---|---|
| A | Lifecycle, admission, timing and cancellation controls on fixtures; full AIR-01 regression | Same runtime files as `c4714b8` |
| B | March/October fixture through the scheduler: success, replay, stage failures, clear/retry, Trino outage, lock/intent/storage faults | Content of `c4714b8`, before it was committed |
| R | Full official 2026-01, 2026-02, then 2026-01 again | `c4714b8` |

Gate R: all eight tasks succeeded on the first try in each run. Bronze and Silver held 1,816,391 rows after the first run and 3,035,835 after the second and third. A two-way comparison of the tables before and after the January rerun found no differences outside the processing timestamps, and February kept its 1,219,444 rows. The comparison tool was fixed during the gate (`7d936a8`): it now reads pinned snapshots with `VERSION AS OF`, because the REST catalog rejects the reader option it used before.

## Known limits

- **One host, one pipeline.** Exclusion relies on one scheduler and one persistent launcher log/lock directory. A writer outside the launcher is not excluded.
- **One month run on the default project.** On 2026-12-22 the DAG ran once on `citibike`, for 2026-01, on an empty stack: all eight tasks succeeded on the first try, and Bronze and Silver each held 1,816,391 rows with no conflicts, the same count as Gate R. Replay, a second month, cancellation and recovery have only been shown on `-itest` stacks. The project name does not keep this DAG away from shared data; what protects it is the paused, manual DAG, the hand-made report, the capacity check and the launcher's single-writer rules. Pause the DAG again after each run, and get Owner approval before the next one.
- **Overlay required.** With `docker-compose.yml` alone, Airflow shows `ModuleNotFoundError: No module named 'air02_contracts'` for this DAG. No job starts and no data is touched. Start Airflow with the overlays shown in [Starting Airflow](#starting-airflow).
- **Operator-assisted.** Someone, or a harness, must refresh the resource report during the run. There is no unattended operation and no SLA.
- **Disk budget.** See [Resource admission](#resource-admission). Redo it before loading more months than the measured two.
- **Conflicts on real data.** The two real months contain no conflicting `ride_id`. Conflict handling is tested on fixtures only, and Silver collects all conflict records in a 1 GiB driver.
- **Unit tests only.** Refusing Bronze data that already holds months outside `2026-01` to `2026-12`, and refusing a snapshot that is missing from Iceberg metadata, have not been shown on a live stack.
- **Accepted exceptions (not coverage).** Inside a DagRun, the gate task was not shown refusing PARTIAL, EMPTY or UNMARKED, and no whole run published an empty COMPLETE. An expired report was exercised before Silver, not before Bronze. Docker, MinIO and Spark storage were never physically filled. The recovery drill was not repeated in Gate R; it relies on earlier fixture evidence.

## Entry points and execution scope

`infra/airflow/dags/batch_pipeline.py` defines `citibike_batch_pipeline`: validate parameters, check infrastructure, download, Bronze, Silver, publication gate, Trino, guarded dbt Gold/DQ, summary. It is paused on creation, manual (`schedule=None`, `catchup=False`), with one active run/task and the `citibike_batch` pool. Create that pool with exactly one slot in the owned deployment before scheduling. The pool supplements launcher exclusion; it cannot exclude an external writer by itself.

The sole DagRun parameter is an exact `month` string from `2026-01` through `2026-12`. A month whose archive Citi Bike has not published yet fails in the download task. No paths, commands, SQL, source URLs, resource budgets, fault switches or launcher timeouts come from DagRun configuration. Backfill validation is read-only:

```bash
python3 /opt/airflow/launcher/air02_tasks.py backfill-plan --months 2026-03,2026-10,2026-03
```

Validate the entire list first, then trigger one month at a time with distinct run IDs. Wait for terminal success and verify current lineage before the next trigger. Do not clear successful historical tasks merely to implement backfill. The harness must use fresh owned project/output identities and explicit fixture versus full-archive provenance.

## Starting Airflow

Set `CITIBIKE_HOST_REPO`, `DOCKER_GID` and `AIR02_RESOURCE_HOST_DIR` (an existing absolute directory) first, then:

```bash
docker compose -f docker-compose.yml -f infra/airflow/compose.launcher.yml -f infra/airflow/compose.batch.yml --profile airflow up -d --build
docker compose exec -T airflow-scheduler airflow pools set citibike_batch 1 "AIR-02 single writer"
```

This loads the DAG paused. The isolated test stacks add the overlays listed at the top of `tests/integration/air02.compose.yml`.

### Before running it on `citibike`

- **Put `AIR02_RESOURCE_HOST_DIR` in the repository's `.env`**, with `CITIBIKE_HOST_REPO`, `DOCKER_GID` and any other Compose value you change. The launcher runs Compose again inside the scheduler, which reads `.env` but does not receive variables exported only in your shell; without it, Compose stops with `required variable AIR02_RESOURCE_HOST_DIR is missing a value`.
- **Start the stack from one checkout.** `docker-compose.yml` names every checkout's project `citibike`, so the project label does not show where a container came from. On `citibike`, the `com.docker.compose.project.working_dir` label of `spark-worker` and `airflow-scheduler`, which mount repository code, must equal the inventory's `repo` (`CITIBIKE_HOST_REPO`). Otherwise the collector reports `NOT_READY` with `ownership/checkout`; run `up -d` again from the right checkout. The worker is checked again at every admission. MinIO is not checked this way, because Compose keeps its container, and the old label, when the checkout changes.
- **Always include `compose.batch.yml`.** It gives the scheduler the stop times used in the accepted runs: 1800 seconds of Airflow task cleanup and 1900 seconds of container grace. With the Airflow and Docker defaults (60 and 10 seconds), a cancelled task can lose its launcher before the job has stopped. As a result, `docker compose stop` can take up to 1900 seconds while a job is being stopped.
- **Recreate containers that fail with `error mounting`.** After a branch switch, an old container can keep a dead bind path. Run `up -d --no-deps --force-recreate <service>` with the same overlays; Trino needed this before the first run.
- **Free enough disk space.** See [Resource admission](#resource-admission).

## Interfaces and lineage

The fixed aliases `bronze-receipt` and `silver-bound` use thin Spark adapters; accepted downloader and Bronze/Silver transformations are reused. Bronze receipt v2 proves a new overwrite snapshot whose parent is the pre-call main snapshot, with unchanged table UUID and matching ready-manifest month/archive/generation. Silver checks the exact receipt snapshot before calling accepted publication code and verifies the returned Bronze ID. Spark executors and all operator-launched writers remain inside accepted AIR-01 exclusion. This receipt observation is not a distributed lease against an unauthorized external writer.

Each task execution clears only its own XCom, creates a new UUID and binds results to persisted DAG/run/task/map index/try/start date. Airflow 2.10.5 public `TaskInstance.try_number` is the stored attempt: do not add one. Dependencies are recomputed from fresh metadata with exact consumed-result digests and recursively validated. Clear/retry invalidates descendants until rerun; retained return values cannot restore validity. The read-only status command fails with STALE if current summary lineage is invalid:

```bash
python3 /opt/airflow/launcher/air02_tasks.py status --run-id <exact-run-id>
```

Summary uses ALL_DONE, depends directly on all eight producers and fails if any is unsuccessful or stale. Nonzero launcher outcomes cannot become success or skip. COMPLETE may contain zero rows; Trino verifies fixed schemas, main refs, snapshot summary marks and pinned reads rather than requiring nonempty data.

## Resource admission

Use `infra/airflow/compose.batch.yml` after the base and launcher overlays. Set an existing absolute `AIR02_RESOURCE_HOST_DIR`; it is directory-bound read-only into the scheduler. The host collector is `infra/airflow/tools/air02_resource_check.py`. Inventory is trusted operator input, not DagRun data. Every stage needs explicit peak byte/inode budgets for the entire Silver union, reserves and independently observed quota/identity evidence. Shared storage capacity is counted once.

Native Linux requires observable local Docker backing and actual quota proof. Docker Desktop additionally requires `air02_desktop_storage.ps1 -OutputPath <absolute-owned-proof.json>` on Windows. This reads current Desktop settings, configured data VHDX and physical drive available space. The Linux collector accepts that fresh proof with `--desktop-proof`. VM virtual free space alone is insufficient. Existing owned scheduler `/tmp`, MinIO data, Spark `/tmp` and launcher-log mounts supply read-only capacity and permission observations. The driver uses a verified same-image/root-user worker witness for default `/tmp`; custom/external data or temp bindings are unsupported and fail NOT_READY. Image-default users are independently read from the immutable image when Compose does not override them. Metadata attestations are mode 0644 so a different scheduler UID can read the read-only bind; they contain no credentials.

To refresh a report on Docker Desktop, run the Windows proof first, then the collector from the checkout that runs the stack. The runs so far used PowerShell 7 (`pwsh`) and a copy of the script on a Windows drive; Windows PowerShell refuses the script where script execution is disabled.

```powershell
pwsh -NoProfile -NonInteractive -File <windows-copy>\air02_desktop_storage.ps1 -OutputPath <absolute-owned-proof.json>
```

```bash
python3 -B infra/airflow/tools/air02_resource_check.py --inventory <absolute-inventory.json> --desktop-proof <absolute-owned-proof.json> --output <AIR02_RESOURCE_HOST_DIR>/attestation.json
```

Reports expire after 300 seconds (future tolerance 5 seconds). Refresh separately before `check_infrastructure`, every writer and the gate. There is no daemon, lease, or automatic bypass. A requested-month budget cannot stand in for the full Bronze month union.

Largest drop in Docker disk free space per stage in Gate R (decimal GB, sampled every few seconds, so true peaks may be higher):

| Stage | Largest drop in the three runs |
|---|---|
| Download (one month, January) | 1.4 |
| Bronze | 2.1 |
| Silver | 4.2 |
| Publication gate | 0.7 |

The estimate made before the run was 3.04 GB for Silver, which was too low, and the declared 4.29 GB left about 3% of margin. Do not reuse that budget for a larger dataset: Silver rereads every loaded month, so its demand grows with the total, not with the month being added. Old Iceberg snapshots and copied Spark jars (about 0.4 GB per application) also stay on disk. On Docker Desktop the virtual disk grows on the physical drive and does not shrink by itself; the drive lost 2.6 GB during Gate R.

RD1 runs admission after accepted intent resolution/preflight/reap, under the same flock before new intent/dispatch. Cached cheap checks run before intent creation and after its fsync; monotonic expiry prevents a backward wall-clock adjustment extending validity. A report is a measurement, not a storage reservation.

Docker socket access uses the actual observed socket group (`stat -c %g /var/run/docker.sock`) via existing `DOCKER_GID`/group_add. Keep the scheduler user unchanged. Propagate all trusted Compose interpolation into the scheduler so nested launcher configuration matches host attestation.

The actual observer now emits resource contract v2. It independently binds the running MinIO container, cached client image and actual Spark worker runtime. Only the fixed standalone deployment with four explicitly observed disabled bucket quotas is currently supported; limited quotas, unknown tenant/topology or failed observations are NOT_READY. Disk free space alone does not prove quota headroom. The read-only disposable client receives credentials only through named inherited environment variables; reports and commands must not contain credentials.

Spark configuration bytes must match the accepted pinned defaults. The probe identifies the Java Worker process (excluding init/shell wrappers), verifies `/tmp` and `/opt/spark/work`, and rejects unsupported path/config overrides including `-d`, `--work-dir`, `--properties-file` and their equals forms. Both AIR-02 Spark aliases carry fixed `AIR02_RUNTIME_GUARD=1`; the adapter checks configuration before session construction and actual Java temporary/block-manager directories before business work. Legacy aliases keep their environment defaults.

## Recovery and exit codes

Writers and gate have zero Airflow retries. Infrastructure has 3 retries/30 seconds; Trino 2 retries/60 seconds. Downloader internal HTTP/MinIO retry behavior is unchanged.

- 65: launch blocked. Inspect current guard diagnostics, resource freshness, lock and pending intent. No automatic writer retry; resolve the cause and rerun deliberately.
- 67: cancellation/timeout with latest owned container and Spark stop evidence, or cancellation before dispatch. The task still fails. Recheck current publication and downstream lineage before rerun.
- 68: stop/start state remains unconfirmed. Block replacement writers. Inspect exact owned container identity and Spark applications; do not treat daemon errors, two absent observations, or an exited Compose client as quiescence.
- Bronze failed without a receipt: the commit may still have happened. Run `citibike_job.py reconcile` first. If it reports a running job, a leftover container or a pending start intent, follow [AIR-01 recovery](air01-job-launch.md) before anything else: a new run is refused until that is resolved, and only a retry of the same task can resolve a witnessed intent. Once `reconcile` exits 0, refresh the resource report and start a new run for the same month. Bronze overwrites the whole month, so the rerun does not add duplicates. A component test shows that a lost acknowledgement prints no receipt; the rerun itself has not been drilled through Airflow.

The persistent start-intent file is created and fsynced before Compose dispatch beneath the launcher log/lock directory, and survives launcher/scheduler recreation. An exact owned witnessed start resolves it. Terminal exited/dead states require a valid nonzero Docker StartedAt timestamp; missing/whitespace/malformed/impossible dates provide no start evidence. A created/absent/unknown container cannot silently discard pending intent. Preserve ambiguous intent and apply the accepted AIR-01 operator recovery procedure; never delete it solely to unblock a retry.

SIGTERM uses the accepted stop/confirmation path. SIGKILL cannot run cleanup: allow the next accepted preflight to resolve/reap the same owned attempt, confirm Spark idle and retain exclusion when unknown. A late running/starting observation invalidates an older stopped conclusion. Failed removal triggers fresh assessment. Exit 67 is never inferred from an earlier confirmation contradicted by the latest observation. See [AIR-01 recovery](air01-job-launch.md).

## Timing worksheet and acceptance gates

The implemented candidate DAG has provisional outer execution timeouts of download/Bronze 95 minutes, Silver 155 minutes and publication gate 50 minutes; launcher work deadlines J remain 60/60/120/15 minutes. These are candidates, not supported worst-case bounds. Budget wrapper/metadata work, lock waiting, pending-intent resolution, every serial preflight/resource observation, J, output drain, settlement and all stop/reconfirmation/removal tails. The up-to-120-second await-start interval is **inside J**; do not add it a second time. Short deadlines can overrun by an observation/polling interval. A Docker command timeout is not a whole-launcher timeout, and local filesystem/DB/OS work has no absolute hard bound. See the [timing worksheet](air02-timing-budget.md) for the conditional arithmetic and explicit residual U.

The minimal remediation is CONDITIONALLY APPROVED and implemented: an AIR-02-only read-only subprocess Spark reader through the existing fetch seam, an optional infrastructure fetch argument with unchanged legacy default, and separated observation/lifecycle budgets. The earlier whole-D10/thread proposal is superseded. Recognized AIR-02 read-only Docker observations use O=10 seconds; wrapped stop/remove retain D=60 and the original methods, giving a 90-second stop-command allowance and 60-second removal allowance. Resource identity uses a copied observation cfg. Unknown/unrecognized commands retain their original budget. Legacy callers keep their existing defaults.

The Spark reader defaults to 10 seconds of observation plus 1 second of TERM/KILL/wait cleanup, with 1 MiB response/normalized-output limits. Complete validated JSON and successful child exit/wait are required for success; incomplete/malformed data, timeout/cancellation or unconfirmed reap is UNKNOWN, never idle or reaped. Linux workers request parent-death KILL, which does not itself establish reaping; other platforms have no equivalent cleanup claim. The worksheet's H=12 is an illustrative conditional complete-fetch allowance needing measured support, not the reader default or a universal wall-time guarantee.

More than two total project one-offs causes refusal before bulk inspect/reap, with complete ID validation and no truncation or automatic cleanup. This caps subsequent lifecycle call counts, **not Docker capture memory**. Docker stdout/stderr are captured before validation; resource stdout is checked against 4 MiB after capture. Oversized-output, parsing/memory and OS behavior remain unsupported/residual U. This limitation is not an identified false-idle/overlap defect, but it cannot be described as a hard transport/output-memory cap.

With G=30, D=60, O=10, S=90 and conditional H=12, the conservative worksheet permits 1592 seconds outside J for download/Bronze/gate and 1713 for Silver, before U. The superseded 1500-second margins did not fit. Current candidate margins of 2100 seconds leave 508/387 seconds respectively for measured residual work. Infrastructure now uses both observation seams: its successful path is conditionally 315 seconds with no project one-offs or 325 with a nonempty accepted set, plus U, inside its 600-second candidate timeout. Infrastructure uses ctx=None, retains stopped foreign leftovers, blocks on active/starting one-offs or pending intent, and performs no writer reap/dispatch. The remaining 285/275 seconds for U is not a measured guarantee.

A conservative cleanup analysis includes two initial stops, two inspections, process waits/escalations and Spark polling overshoot, followed by pump join, final inspection, optional extra stop/reconfirmation and failed-removal rechecks. F1 allowance G+3D+S+10=310 seconds is an eligibility check, not the entire cleanup budget. `compose.batch.yml` and the owned test overlay supply core killed-task cleanup=1800 seconds and scheduler container grace=1900; the Gate A timing controls exercised them, but they are not proven bounds. Two possible 1800-second reap waits cannot both be promised inside 1900. Execution timeout, framework cleanup and container grace are separate mechanisms; scheduler SIGKILL has no graceful allowance. No host-loss cleanup guarantee follows. Shared deployment remains gated.

The rest of the timing controls ran for Gate A and were accepted with it; the evidence is outside the repository. The candidate timeouts above are still not proven worst-case bounds. Historical motivation remains valid: the legacy socket-timeout10 fetch took 12.82 seconds in an owned slow-response probe and continued after SIGTERM set its flag. That demonstrated a missing whole-request bound, not writer overlap or corruption; the unchanged legacy default is distinct from the AIR-02 reader.

External evidence is at `D:\Citibike\air02-implementation-20261220` (`/mnt/d/Citibike/air02-implementation-20261220` in WSL). Conditional authority is recorded by `timing-extension-approval-state.json` and `timing-matrix-60711f3f/owner-timing-approval.txt`; these record the conversation and do not self-approve acceptance. Gate B evidence is in `D:\Citibike\air02-gateb-20261221` and Gate R evidence in `D:\Citibike\air02-gater-20261222`. These folders are local to the operator's machine.

Gate A requires actual pinned-engine compatibility, applicable targeted lifecycle/admission/receipt controls, capacity, grounded timing, no false idle, no introduced overlapping writers, and **full unchanged AIR-01 regression PASS before claiming Gate A**. Run AIR-01 serially with other job/fault probes because G5 observes labeled creates globally. Gate B requires the complete actual-scheduler fixture/failure/clear/recovery matrix; AIR-01 evidence must also remain applicable to the final candidate. The broader timing worksheet proposes additional coverage; it does not independently expand Owner authorization or make every proposed row a new mandatory gate. Missing evidence for an applicable approved requirement remains non-PASS.

Gate R requires two full real NYC months M1<M2 in scope and M1 replay, exact distributed before/after business-multiset comparison and current COMPLETE lineage. The comparison helper drops only the three documented processing timestamps, binds AFTER to current heads/COMPLETE, and verifies actual Iceberg ancestry. A fixture or header/partial archive is not real-data acceptance. Gate C requires all applicable unit/Batch/Streaming suites, lint/syntax/Compose checks, independent review and evidence tied to exact final bytes. FAIL/BLOCKED/INCONCLUSIVE/skips are non-PASS.

The historical accepted eight-task scope did not include dbt Gold. The current candidate adds only the guarded Gold/DQ step described above; maintenance, full-scale reconciliation and business-transform rewrites remain outside this extension. No shared-stack DAG activation, commit, push or merge is authorized by this documentation.

## Gate A evidence verification and cancellation metadata

The feasibility entry point now computes a technical verdict from an explicit pinned evidence index:

```bash
bash tests/integration/air02_batch_e2e.sh --gate feasibility \
  --project <owned-itest> --output <fresh-absolute-output> \
  --evidence-index <absolute-evidence-index.json>
```

The trusted index identifies the exact final source manifest, immutable runtime images and raw evidence files by SHA256. The verifier checks the actual eight-task lineage/event/publication chain, archived resource admissions, D7 refusal, real admission-expiry and declared-demand controls, both metadata cleanup controls, supported timing/Owner-A paths, unchanged AIR-01/N1 regression, and final-candidate tests/quality. Missing/corrupt/mismatched/incomplete evidence stays nonzero. JSON duplicate keys, nonfinite values and escaping artifact paths are rejected. The shell writes per-case results and an aggregate summary. The `fixtures`, `recovery` and `regression` selectors take a separate Gate B `--evidence-index` and recompute their verdicts from pinned raw evidence with `air02_matrix_evidence.py`; without an index, or with any missing case, they stay BLOCKED. `real` is always BLOCKED: Gate R was run by a separate driver kept with its evidence, using `air02_real_check.py` for the comparison. A technical PASS does not set `approved_for_scheduler_matrix` and does not authorize deployment or Gate B.

The entry point obtains current deployment identity and a separate actual paused/quiescent observation before verification. The latter must remain within120seconds when checked; this is only a test-readiness observation window. The accepted300second resource-report admission contract and all launcher/Airflow timing semantics are unchanged. Historical admissions are evaluated at their recorded check time against the archived raw report, not against the later review clock.

For cancellation, physical/process stop and metadata completion are distinct. Cleanup does not emit its full stop witness while the exact DagRun remains queued/running or any expected TI is nonterminal. If processes/containers/Spark/intent are idle but metadata is incomplete, it writes `physical-stop-metadata-pending.json`, returns BLOCKED and leaves the DAG paused. Do not unpause, set up another run, clear tasks or interpret that physical-only witness as complete cleanup.

A supported explicit manual step is available only for the exact source-bound fixture scope/run:

```bash
docker exec <verified-owned-scheduler-id> python3 -B \
  <mounted-candidate>/tests/integration/air02_targeted_fixture.py \
  --inside finalize-cancel --expected-scope-sha256 <current-exact-proof-sha256> \
  --expected-run-id <current-exact-run-id>
```

The command verifies the read-only scope, current source/config, all owned DAGs paused, no other active run, actual physical/process quiescence, and exactly eight unmapped expected TIs. It marks only `None` rows with no PID/job/start/queue history as failed, then marks that canceled DagRun failed. Active, unknown or previously started nonterminal rows are refused. Already terminal task outcomes are preserved. It never clears a task, deletes an intent or issues a Docker lifecycle command. It then rereads actual state and requires full physical/process plus terminal-metadata postconditions. Keep the original failed run/evidence; this step does not relabel a failed pipeline PASS. If any observation is unknown, remain paused and stop.

After the explicit manual step, repeat cleanup/full owned-state verification before any new run or unpause. Actual queued/all-None and mixed scheduled/never-started controls exercise the same command and ensure no Batch task or container is started.
