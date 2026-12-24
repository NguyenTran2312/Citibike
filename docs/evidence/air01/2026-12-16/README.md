# AIR-01 — first remediation evidence (historical)

These curated results belong to the first, uncommitted remediation. They do not establish
acceptance of the final candidate. The independent December 18 full run subsequently ended
127 PASS / 2 FAIL and reproduced the unsafe created-attempt retry (N1).

- [Lifecycle fault results](verification/faults/faults-results.json), [console](verification/faults/run.txt).
- [Private-daemon fault results](verification/daemon/daemon-faults-results.json), [console](verification/daemon/run.txt).
- [Launcher tests in Airflow](verification/static/airflow-launcher-unit.txt), [unit regression](verification/static/unit-regression.txt).
- [Pre-remediation reproduction](reproduction/faults/faults-results.json).
- [Manifest of eligible files](manifest.json).
- [Latest targeted remediation](../2026-12-18/README.md).

Raw log curation records retain source hashes and replacements. Existing curated payloads are unchanged.
The complete failed independent run and 387-file checksum inventory remain preserved outside Git at
`D:/Citibike/air01-post-remediation-verification-20261218/`.
Reproduction: use the scripts and the fresh-state requirements in the latest README; do not reuse old run IDs or output directories.
