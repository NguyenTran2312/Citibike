# BAT-12 — curated execution evidence (2026-12-10)

Reviewed base: `a4ab4780830c9e661d202c05c0cbf97a225f8e7b`. Branch: `test/bat-12-data-quality`.
Đây là evidence từ **original implementation run**. Independent reproduction được
ghi riêng tại [independent acceptance](../../../bat12-independent-acceptance.md).

## Actual original results

| Suite | Actual result | Retained evidence |
|---|---|---|
| Python | 182 passed, 0 failures/errors/skips | [final-unit.txt](final-unit.txt), [JSON](final-unit.json) |
| Spark/Iceberg Batch | 93 passed, 0 failures/errors/skips | [final-batch.txt](final-batch.txt), [JSON](final-batch.json) |
| Streaming Spark | 58 passed, 0 failures/errors/skips | [regression-streaming.txt](regression-streaming.txt), [JSON](regression-streaming.json) |
| Real-stack Silver E2E | 49 PASS, 0 FAIL, exit 0 | [run summary](e2e-final/run.txt), [execution](e2e-final/execution.json) |
| Ruff, Python 3.8, shell syntax, Compose, whitespace | PASS | [static.txt](static.txt), [JSON](static.json) |
| Audit-binding RED | 1 intentional failure, exit 1 | [red log](audit-binding-red.txt), [JSON](audit-binding-red.json) |
| Audit-binding GREEN | 1 passed, exit 0 | [green log](audit-binding-green.txt), [JSON](audit-binding-green.json) |

Final unittest total **333 passed**, không cộng baseline/repeat hoặc independent
runs. [summary.json](summary.json) giữ original results. Expected malformed-CSV/
schema error traces thuộc negative tests; không coi mọi dòng ERROR là suite failure.

## Acceptance evidence và reproduce

[acceptance-cases.csv](acceptance-cases.csv) giữ nguyên 56 case results (7 new
tests + 49 E2E checks): purpose, input, expected, actual, status và reproduce command.
Chỉ cột evidence locator được cập nhật sau curation; không sửa outcomes.

- Uniqueness/identifiers, exact duplicates, legitimate trips, NULL policy, DST ở
  hai endpoints, elapsed duration và ba full-batch reruns: `final-batch.txt`.
- Reconciliation: **17 = 8 Silver + 1 clean duplicate + 7 conflict occurrences + 1 rejected**.
  [Initial](publication-initial.json), [rerun](publication-rerun.json),
  [recovered](publication-recovered.json), [refused](publication-refused.json)
  captures giữ đầy đủ pinned snapshots và business columns.
- Actual SIGKILL/exit 137: [driver crash log](<e2e-final/06 silver killed after the audit commit.txt>).
  PARTIAL/exit 1: [status after crash](<e2e-final/07 silver status after the crash.txt>).
  Recovery/COMPLETE và refused-run snapshot preservation: run summary + captures.
- Trino: [schema](e2e-final/trino-describe.json), [UTC](e2e-final/trino-utc.json),
  [New York](e2e-final/trino-ny.json), [audit](e2e-final/trino-audit.json),
  [Silver mark](e2e-final/trino-run-trips.json), [audit mark](e2e-final/trino-run-trips_conflict_audit.json).

Portable commands và individual-test selection: [handover](../../../bat12-handover.md#cách-chạy).
Chạy từ repository root, mount `$PWD`; dùng Compose project mới kết thúc `-itest`
và ports chưa dùng. Historical JSON argv, environment snapshots và run logs chứa
host paths đúng lúc chạy, không phải portable reproduction instructions.
[source-files.json](source-files.json) giữ reviewed executable fingerprints;
[environment.json](environment.json) giữ original runtime versions/image IDs.

## Retained versus archived

Retention plan từ independent review đã phân loại đúng 101 existing files, không
có thiếu/trùng path hoặc byte-count inconsistency. **35 original files** được giữ
trong Git (recommended original total 425,280 bytes). README, CSV locators, manifest
và changed-file inventory được cập nhật; raw logs/results khác byte-for-byte unchanged.
Actual retained sizes/hashes nằm trong [manifest.json](manifest.json), không dùng
recommended pre-curation byte total làm số đo sau khi metadata đổi.

**Complete original archive**, ngoài Git:

- Filename: `bat12-original-evidence-2026-12-10.zip`.
- ZIP bytes: 382,132; original uncompressed bytes: 2,881,591.
- SHA-256: `f5a03459fa5240eb43fb0431f35652e71d3333537159bcb0abd77118a13f1d14`.
- Integrity: CRC pass; all **101/101 member SHA-256** verified trước khi loại file.
- Durable local directory: `D:/Citibike/bat12-finalization/archive/` (ZIP,
  `archive-receipt.json`, `original-files.json`, `evidence-retention-plan.json`).
- 66 archive-only files không còn là local repository references. Để xem chúng,
  mở/extract original ZIP; entry names được giữ nguyên, không rename hoặc sửa logs.

Archive-only groups: baseline/intermediate runs; `e2e-environment-failure/`;
`e2e-verified/`; verbose E2E steps trừ hai fault-injection logs giữ lại; source
fixture notices; service-stop records; earlier Ruff environment/download failures.
Original README, CSV, inventory và manifest cũng có bản gốc nguyên vẹn trong ZIP.

## Historical failures preserved, resolved

Docker credential-helper failure, Ruff read-only cache/hash-mismatched download,
và stale WSL cwd trước host-Python comparison được giữ trong complete archive.
Không bypass hash validation hoặc làm yếu tests. E2E corrected harness pass 49/49.
Implementation subagent review và audit-binding red/green được ghi trong
[review.md](review.md); đây là review giai đoạn implementation, khác với full
independent acceptance sau đó.

## Limits và operational contract

Fixture acceptance không chứng minh full-scale #28, 35M-row capacity/Jan–Oct coverage
hoặc legacy migration. Không thêm dbt/Airflow. Full-table overwrite, conflict collect
về driver, retained provenance và single writer/sequential downstream vẫn áp dụng.
Downstream chỉ sau **Silver exit 0 AND status exit 0 (COMPLETE)**; không overlapping
batch reader. Live readers trong lúc publish không có cross-table atomicity.
No dev tables/volumes were changed; test volumes remain preserved.

[files-changed.json](files-changed.json) liệt kê final BAT-12 candidate files;
manifest liệt kê từng retained evidence file với bytes/SHA-256 (trừ self-hash).
Hosted CI và Project Owner approval là gates riêng, không suy ra từ local acceptance.


## Whitespace validation of preserved artifacts

Source, documentation và metadata pass Git whitespace checks; CSV CRLF được nhận
diện đúng. Raw `.txt` execution logs chứa original trailing spaces/progress output
và blank lines. Chúng được giữ byte-for-byte theo original SHA-256, không normalize
để làm sạch diff. Full staged whitespace diagnostics được lưu ngoài repo trong
finalization records; không có source/docs whitespace defect bị bỏ qua.
