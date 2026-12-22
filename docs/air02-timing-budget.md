# AIR-02 timing budget and verification status

Status: **IMPLEMENTED CANDIDATE UNDER VERIFICATION — Gate A remains OPEN.**
Owner CONDITIONALLY APPROVED the minimal AIR-02-only timing remediation and owned
cancellation/recovery/regression tests. Documentation and conditional arithmetic
establish neither acceptance, a complete-work/cancellation guarantee nor an SLA.

The recorded verification snapshot has 443 pure unit tests and 31 Airflow tests
passing. Only the earlier actual owned **inner-deadline** timing case is recorded
here as PASS; no other cancellation/recovery case or full matrix is claimed PASS.
That result covers its recorded source identity, not every later candidate.
The full unchanged AIR-01 regression must pass before Gate A can be claimed.

The inspected source has G=30 seconds, lifecycle Docker timeout D=60 seconds,
Spark confirmation S=90 seconds, and lock wait L=120 seconds. The DAG has
95/95/155/50-minute candidate outer execution timeouts for download/Bronze/Silver/publication
gate, against launcher job deadlines J=3600/3600/7200/900 seconds respectively.
The owned overlay supplies Airflow core cleanup 1800 seconds and container stop
grace 1900 seconds. These remain provisional.

The implemented minimal remediation distinguishes **read-only observation timeout
O=10** from **lifecycle timeout D=60**. The opt-in AIR-02 Spark reader defaults to
10 seconds of observation plus 1 second of cleanup; its existence is not runtime
acceptance. The AIR-02 Docker adapter enforces at most two total project one-offs
before bulk inspection/reap. Stop/removal retain the original lifecycle object and
timeouts. Legacy callers keep their existing defaults; do not apply blanket D=10.

## Sources and scope

- [Launcher](../infra/airflow/launcher/citibike_job.py): Docker operations,
  plan_preflight, preflight, LaunchLock, StartIntent, run_job, _launch,
  stop_job, _stop_outcome and _settled.
- [AIR-02 admission](../infra/airflow/launcher/air02_launch.py),
  [resource observations](../infra/airflow/launcher/air02_resources.py),
  [execution wrappers](../infra/airflow/launcher/air02_tasks.py), and
  [Trino protocol](../infra/airflow/launcher/air02_trino.py).
- [DAG](../infra/airflow/dags/batch_pipeline.py) and
  [owned overlay](../tests/integration/air02.compose.yml).
- Pinned-image clear/reap source archive:
  `D:\Citibike\air02-implementation-20261220\airflow-clear-and-kill-api.txt`.
  The same external evidence directory is
  `/mnt/d/Citibike/air02-implementation-20261220` in WSL. Record the archive digest
  with subsequent runtime observations.
- Conditional approval record: `timing-extension-approval-state.json` and
  `timing-matrix-60711f3f/owner-timing-approval.txt` in that evidence directory.
  These record Owner conversation authority; they do not self-approve Gate A.
- Verification snapshot: `timing-frozen-pure-a04f91.{json,txt}` (443 tests),
  `timing-frozen-airflow-f205f5.{json,txt}` (31 tests), and
  `timing-case-inner-deadline-5ff2a465/summary.json` (one actual timing case).
  Later run output must be checked separately against its exact source identity.

Core StartIntent, flock, preflight/reap, stop, and ownership semantics must remain
unchanged. If remediation requires changing a core safety routine rather than
using the reviewed AIR-02 observation/fetch seams, stop for additional Owner
approval. Historical AIR-01 results do not validate new timing behavior.

## Symbols and limits of the arithmetic

All numbers below are seconds. D and O are nominal subprocess timeouts; G+D is
the Docker stop command allowance. Process creation, timeout delivery, kill/wait,
OS scheduling, filesystem operations and logging can overshoot these values.

Let H be a demonstrated **complete Spark fetch wall duration**, including helper
termination/reaping overhead. The unchanged legacy fetch_master uses
urlopen(timeout=10) followed by resp.read(); that socket timeout does not establish
H, since a slow-trickle body can keep reading indefinitely. Reviewed AIR-02 callers
instead select the separate read-only subprocess reader through the existing seam.

The reader enforces a total observation deadline (default 10 seconds), response
and normalized output limits of 1 MiB, and explicit TERM/KILL/wait cleanup (default
1 second). It rejects incomplete declared bodies, invalid JSON/schema and unknown
state. Trusted callers may choose observation at most 10 seconds and cleanup at
most 2 seconds; these are not DagRun overrides. Success requires complete validated
JSON and successful child exit/wait. Unconfirmed reap after KILL raises UNKNOWN,
never idle or reaped. Linux parent-death KILL is requested but does not prove reap;
other platforms have no equivalent parent-death cleanup claim.

For the conditional worksheet only, H=12 is an illustrative complete-fetch
allowance that still needs measured support, including residual overhead. It is
neither the default 10+1 profile nor a demonstrated universal 12-second bound.
Creation/kill/fs stalls remain explicit unsupported elapsed-time cases.

If complete fetches satisfy H, Spark polling has these conservative allowances:

- W(0)=H: even zero-second confirmation performs one fetch.
- W(S)=S+H+2: the final fetch can begin after a two-second polling sleep.
- With H=12 and S=90, W(S)=104.

Use an explicit residual term U for wrapper/DB work, filesystem/fsync, source
reads, parsing/logging, process creation, scheduling and transport overshoot.
There is no source-enforced finite bound for U. Any numerical fit requires a
documented supported environment and measured residual allowance; do not set U=0
in an acceptance conclusion.

## Entry-to-dispatch paths and arbitrary prior-attempt counts

The order is: wrapper execution record/dependency validation; launcher log/config
setup; flock acquisition; pending-intent resolution; preflight; final resource
admission; dispatch guard; durable intent create/file+directory fsync; second
dispatch guard; job deadline anchor; Popen.

| Path | Nominal timed work before dispatch | Required outcome on uncertainty |
|---|---|---|
| Lock cannot open/acquire, or cancellation while waiting | L+0.2 polling overshoot, after filesystem setup | No new intent/start; non-success |
| Existing unresolved/corrupt/unreadable intent | At most one container observation if valid record, plus filesystem work | BLOCKED; retain unresolved evidence |
| Foreign active/starting job or observation failure | Project ps and optional bulk inspect | BLOCKED; never reap foreign work |
| Eligible earlier attempts | Affine expression below | Every removal must be confirmed before replacement |
| Admission/guard failure or cancellation | Observation work plus bounded metadata validation | No Popen; clear only this just-created unused intent when applicable |
| Intent persistence failure | File/directory I/O | No Popen; retain uncertainty if cleanup cannot be confirmed |
| Popen raises before a Compose child exists | Spawn attempt and unused-intent cleanup | Launch failure; no inferred writer success |

Let R be eligible active prior attempts and E eligible exited/created leftovers.
Every reaped active attempt also enters the removal loop. Let B=1 if the ps query
returns any project-one-off IDs, otherwise B=0. Under the opt-in observation
adapter, the successful preflight path has:

```text
P(R,E,B) = (1+B)O
         + R[(G+D) + O + O + D]
         + E[O+D]
         + W(S if R>0 else 0)
```

These terms are ps/bulk inspect, active stop/post-stop inspect/logs/removal,
exited logs/removal, and final Spark confirmation. A valid pending intent can add
one O observation before preflight; filesystem work is in U. Earlier failures
return sooner in timed-call accounting, but do not prove quiescence.

For the unchanged legacy Docker object, substitute D for every O and omit the
AIR-02 count limit. Then P grows without bound as R+E grows. A one-prior-attempt
assumption is not a source mechanism. Foreign-exited entries also add metadata,
formatting and logging work.

### Enforced AIR-02 count boundary and output-size limitation

The AIR-02-only Docker observation adapter queries the same exact project and
one-off label filters and refuses **more than two total project one-offs before
bulk inspection or any reap**. It validates the complete returned ID set, never a
truncated/filtered subset. Excess/malformed/unobservable input raises DockerError
and follows the existing BLOCKED path. It does not automatically clean up. Only
reviewed AIR-02 callers select the adapter; legacy behavior stays intact.
Observations of absence/unknown state retain the existing strict semantics.

This count limit bounds subsequent inspect/reap call counts after successful
complete validation; it does not bound subprocess capture memory. Docker stdout
and stderr are captured before validation. Resource-observer stdout has a 4 MiB
post-capture check; this is also not a transport memory cap. Logs-tail truncation
occurs after capture. Oversized Docker output, parsing/memory pressure, OS failures
and transport overshoot remain unsupported/residual U. Record observed output
sizes and residual cost in the supported environment. This limitation is not an
identified false-idle/overlap defect or a reason to discard the conditional call
counts, but the implementation must not be described as having a hard Docker
capture-memory bound. Spark's 1 MiB reader limits are a separate mechanism.

Under this mechanism R+E<=2, not just an operator assumption. With O=10,D=60,
G=30,H=12:

| Prior attempts | P, excluding pending-intent resolution and L |
|---|---:|
| No project one-offs, R=E=0 | 22 |
| R=0,E=1 | 102 |
| R=0,E=2 | 172 |
| R=1,E=0 | 294 |
| R=1,E=1 | 364 |
| R=2,E=0 | 464 |

If the cap is absent, disabled, bypassed, or cannot observe the complete set,
retain the affine budget and mark this finite-count profile BLOCKED. A second
read-only wrapper snapshot without enforcement under the existing launch boundary
does not establish the count at actual preflight.

## Admission, wrapper and helper costs

Current resource-contract-v2 observe_identity performs **15 sequential Docker
commands** on its successful path:

| Observation | Calls |
|---|---:|
| info, context show, resolved Compose config | 3 |
| Images for the six required services | 6 |
| Worker ps, inspect, effective-runtime exec | 3 |
| MinIO ps and inspect/topology verification | 2 |
| Cached MinIO client image identity | 1 |
| Total | 15 |

These read-only calls use an AIR-02 resource cfg copy carrying O while the
lifecycle cfg retains D; they do not justify changing stop/removal. At O=10,
admission observation work is 150 nominal seconds. Using the original D=60 for
all 15 observations would instead allow 900 seconds. The adapter caps recognized
read-only commands; unrecognized calls retain their original command budget.

Silver additionally has a 120-second total Trino query for full Bronze month
coverage. Allow 121 conservatively including one best-effort cancellation; an
unsuccessful query prevents dispatch. Report reads, schema/digest checks and both
dispatch guards add U. Guards must revalidate after intent fsync; an expired
report blocks dispatch instead of extending TTL.

The host collector/physical quota proof refresh is a separate explicit operator
or harness checkpoint, not an instantaneous in-task operation or background
daemon. Its own duration and proof age must be recorded. A resource report fresh
before lock/reap can expire before final admission.

Wrapper DB work is also real work. Each unique upstream producer entails a TI
lookup and two XCom reads per recursive validation traversal; traversal runs
before and after the child, with additional own-record operations. SQL round
trips depend on the actual Airflow/backend path. No local metadata query deadline
is established here. Final framework XCom persistence occurs after the operator
returns and is outside the operator's execution-timeout context in
[pinned TaskInstance execution](https://github.com/apache/airflow/blob/2.10.5/airflow/models/taskinstance.py#L702).
Record it separately from the wrapper post-child checks.

### Infrastructure's conditional 600-second worksheet

The infrastructure wrapper now selects the bounded reader and observation adapter.
It removes AIRFLOW_CTX before the accepted check, so ctx=None: active/starting
one-offs block, foreign stopped leftovers are retained/reported without an
eligible-prior reap loop, and pending intent blocks rather than being resolved.
It acquires no writer lock, creates no intent and dispatches no writer.

With O=10 and illustrative H=12, the successful path has:

| Infrastructure work | Nominal seconds before U |
|---|---:|
| Compose service ps | 10 |
| Initial Spark capacity fetch | 12 |
| Preflight project ps and optional bulk inspect | 10 if B=0; 20 if B=1 |
| Preflight zero-second Spark-idle fetch | 12 |
| Trino checks sharing one 120-second deadline, conservative cancellation allowance | 121 |
| Resource identity, 15 observations | 150 |
| Total | 315 if B=0; 325 if B=1 |
| Remaining allowance inside 600 | 285 if B=0; 275 if B=1 |

B=1 means a nonempty accepted one-off query; the N<=2 cap does not add per-entry
reap work here. Thus the current 10-minute timeout has a conditional 315/325+U
fit, not a measured universal guarantee. Wrapper/DB/source/log/report/transport
and OS residuals still need support. The optional fetch argument leaves the
legacy infrastructure default unchanged when no fetch is supplied.

Infrastructure has four attempts with three 30-second delays; Trino readiness has
three attempts with two 60-second delays. Per-attempt timeouts are not whole-task
or DagRun budgets. Validate (1 minute), summary (2 minutes), and status are dominated
by metadata/CPU work; status has no independent whole-command deadline shown here.

## Dispatch, job deadline and every completion/cleanup branch

The job deadline anchor is after before_dispatch, guards, and durable intent
persistence, immediately before Popen. It excludes those earlier phases.
Await-start runs inside the job interval; do not add a second 120 seconds to J.

Await-start can overrun its own nominal interval by one observation plus 0.2
seconds, and the running loop polls every 0.5 seconds. A generic accounting is
max(J+0.5, spawn_duration+min(120,J)+O+0.2), plus U. Short-deadline tests must
include the observation overrun. Production J>=900 does not excuse unbounded spawn.

| _launch path | Additional nominal work |
|---|---|
| Timeout, cancellation, start unconfirmed, launcher error | Direct _stop_outcome below |
| Child exits, settled stopped container | Pump join 30; up to three O inspections/two 2-second backoffs; removal D |
| Child exits, state unknown | Same settlement, without confirmed removal; non-success/UNKNOWN |
| Child exits, absent or still created | Launch failure; created branch attempts removal D |
| Child exits, container remains running | Settlement prefix followed by _stop_outcome(client-lost) |

Normal settlement plus removal is 30+3O+4+D. For O=10,D=60 this is 124 seconds.
It is not valid to assume every child exit follows only this shorter path.

_end_process(proc,t) has a nominal t+20 maximum: initial wait t, then TERM and KILL
with ten-second waits. Neither process exit nor successful OS kill is guaranteed.

stop_job's longest structural branch includes first stop, failed-stop handling,
optional second stop, two inspections, process waits and Spark confirmation:

```text
C_stop = 2(G+D) + 2O + (30+50) + 2 + W(S)
       = 386  for G=30,D=60,O=10,H=12
```

The no-retry branch is (G+D)+O+50+W(S)=254. Errors/known-running observations can
exit earlier with unconfirmed state.

_stop_outcome then has pump join 10, latest inspect, at most one additional stop
and inspect/Spark confirmation, removal, and failed-removal inspect/Spark recheck:

```text
C_tail <= 10 + 3O + (G+D) + D + 2W(S) = 398
C_direct <= C_stop + C_tail = 784
C_client_lost <= (30+3O+4) + C_direct = 848
```

These are conservative structural overapproximations: some maxima cannot occur
together. Keeping that slack is preferable to omitting a branch. Intent observe,
unlink/directory fsync and outcome logging add U.

The internal F1 recovery deadline G+3D+S+10=310 and reserve G+2D+S+10=250 are
eligibility checks for the extra stop, not a total cleanup deadline. Final removal
and failed-removal rechecks can occur afterward. Do not substitute 310 for C_tail
or for total cleanup.

A failure to confirm Docker, Spark or the pending-start witness yields
STOP_UNCONFIRMED/non-success. Forced termination may prevent an exit-68 record;
absence of a result/record is not proof of quiescence. Existing lock/pending/visible
container guards must prevent replacement overlap.

## Outer timeouts: conditional arithmetic, not acceptance

Use J + L + intent_resolution + P + admission + completion + U. For the enforced
N<=2 adapter profile and illustrative conditional H=12, take worst R=2,E=0, pending resolution O,
L=120, admission 150 (+121 for Silver), and conservative completion 848:

| Stage | Work outside J before U | Superseded margin | Current candidate margin | Remaining for U |
|---|---:|---:|---:|---:|
| Download/Bronze/gate | 1592 | 1500 | 2100 | 508 |
| Silver | 1713 | 1500 | 2100 | 387 |

Thus observation-only O=10 with lifecycle D=60 did not justify the superseded
85/85/145/40-minute values through this conservative worksheet. The earlier
blanket-D=10 calculation does not apply to the approved minimal remediation.

The current provisional outer values **95/95/155/50 minutes** each provide a
2100-second margin. They leave conditional residual allowances of 508 seconds for
Download/Bronze/gate and 387 seconds for Silver. This is not a claim that measured
U fits. Without the enforced count profile, the affine path has no fixed
complete-work argument.

An unimplemented alternative, outside this minimal remediation, is an explicit
AIR-02 wrapper boundary time budget that refuses
new work when its remaining allowance is insufficient and requests cancellation
on expiry. That promises an attempt to terminate/fail closed, not completion of
all leftovers or business work. It must actually enforce its checks at reviewed
boundaries and measure cancellation latency; an alarm alone cannot make fsync,
DB, or OS kill finish. Pending uncertainty must persist. Do not silently convert
a time budget into state cleanup, a new lease, or altered core reap/stop rules.

## Actual Airflow cancellation and container grace

The archive shows running-task clear transitions the TI to RESTARTING and marks
its job RESTARTING; delivery to the task depends on the actual runner/heartbeat
path. It does not synchronously establish container or Spark quiescence.

Execution-timeout handling calls on_kill and re-raises; BashOperator delegates
on_kill to the subprocess hook. This does not itself establish that an 1800-second
wait applies to each descendant/session. Archive the effective hook, task runner,
LocalTaskJob and scheduler cleanup call sites from the exact image and record
actual PID/PPID/PGID/SID and signal recipients.

The archived reap_process_group can wait up to 1800 seconds after TERM and again
after KILL when processes survive. Process enumeration/signalling also takes time.
Container grace 1900 therefore does not cover every possible two-wait escalation.
Conversely, different paths may bypass that reaper or finish the TI before the
launcher completes its own cleanup. Do not add/subtract these timers as though
they are a single common deadline. Scheduler SIGKILL has no graceful allowance.

## Owned acceptance evidence and proposed measurement coverage

All cases use approved owned images, project/storage, fresh evidence, event
capture before first dispatch, and source/image/config digests. No shared-stack
faults, implicit enablement, unreviewed job/SQL overrides, or intent deletion.

Owner acceptance requires grounded timing, no false idle, no introduced overlapping
writers, actual approved cancellation/recovery controls and the full unchanged
AIR-01 regression before Gate A PASS. The table is the proposed broader measurement
worksheet, not a new mandate that every row be run beyond the approved scope.
Requirements separately present in the approved specification still apply. Record
which rows have actual evidence, unit-only coverage, are deferred, or unsupported;
never convert missing evidence into PASS.

| Case | Proposed stimulus and evidence |
|---|---|
| Effective profile | Record O/D/G/S/L, helper deadline/reap budget, actual command routing, outer timeouts, core cleanup and container grace; verify stop remains 90 and removal 60 |
| Clean start and N=0/1/2 | Measure every scan/inspect/log/stop/rm and spawn/witness; include R=2, R=1/E=1, E=2; prove >2 refuses before bulk inspect/reap/intent/Popen |
| Unknown/corrupt ownership | Bad/missing inspect and pending record; prove BLOCKED, retained evidence and zero replacement dispatch |
| Bounded fetch | Headers stall, body stall, slow trickle, oversized JSON, invalid JSON, helper timeout and kill/reap failure; never report unknown as idle |
| Inner deadline | Fixed owned probe reaches a short test-only J; observe timeout detection, TERM/KILL waits, container/app end, final classification and intent state |
| Airflow execution timeout | Reviewed test-only outer timeout expires before J; trace on_kill, TI failure, launcher/container cleanup, actual reap path and replacement exclusion |
| Clear/mark-failed while running | Exercise both actual metadata transitions; record heartbeat/signal latency, fresh execution UUIDs and supported downstream clear suffix |
| Client exit/F1/F2 | Real client loss; absent then late-running/created; stop refusal; failed rm then running/unknown; invalid/valid start timestamps; assert zero false stopped outcomes |
| Admission expires | Delay lock/reap and intent fsync across report TTL; prove zero dispatch on stale proof, then explicit fresh proof plus safe recovery succeeds |
| Scheduler TERM | Measure 1800/1900 interaction and process groups; graceful supported path completes required inner handling without premature outer KILL |
| Scheduler kill/recreation | Preserve the exact log volume/lock/intent bytes; prove replacement exclusion until accepted witness/recovery, without requiring a final launcher result |
| Framework/metadata/IO | Measure begin/dependency/revalidation/XCom persistence, log backpressure and owned ENOSPC/EACCES; no success or quiescence inferred from missing output |

Instrumentation must preserve core routine bytes: use external PID/event observers
and reviewed call-boundary instrumentation/adapters that execute the actual Docker
commands. Put timing records in separate evidence files so the result stdout
last-line contract remains intact. Record monotonic start/end, operation, requested
timeout, elapsed time/overshoot, exit/exception, owned IDs, signal and state.

Report per-case expected/actual outcomes, test counts, unexpected skips, complete
lifecycle spans, resource peaks and unsupported/unmeasurable cases. Unsupported
filesystem/DB/OS behavior or missing events is BLOCKED/INCONCLUSIVE, never PASS.
Gate A remains open until the applicable approved evidence is established on the
final candidate, including the full unchanged AIR-01 regression. The snapshot
above is limited evidence, not complete timing acceptance or activation authority.
