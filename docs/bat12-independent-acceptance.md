# BAT-12 — Independent technical acceptance

Verdict: **GO for commit and PR integration**; no P0–P2 finding hoặc acceptance-blocking defect.
Nguồn verdict và xác nhận chín criteria: independent acceptance được Project Owner
chuyển trong yêu cầu “BAT-12 (#26) — Finalize Candidate and Open Pull Request”.
Các artifacts dưới corroborate kết quả thực; đây không phải GitHub APPROVED review
hoặc Project Owner merge approval. Hosted CI là gate riêng trên pushed commit.

## Candidate được kiểm tra

- Repository: `NguyenTran2312/Citibike`; branch `test/bat-12-data-quality`.
- Reviewed base: `a4ab4780830c9e661d202c05c0cbf97a225f8e7b`.
- 247 inventoried file hashes, tracked diff và Git state không đổi giữa before/after
  independent review. Finalization kiểm tra lại 247 hashes và tracked diff: không drift.
- Full inventory fingerprint: `b6217230d227a8c76a789b9f178d75f5ef354b1a9349518d36bb65e39fce642c`.
- Changed inventory fingerprint: `9a4001f68f6749437c2f40a18923a3ca63518738436ca7e56e1a9e352443932c`.
- Tracked diff SHA-256: `fa6fd4928d561a1826d80f57979eea7b541a825b025f9d1a95b4bc5c57d5e514`.
- Executable candidate giữ nguyên khi curate evidence và cập nhật docs; không rerun
  complete matrix trong finalization vì source/tests fingerprints không đổi.

## Implementation evidence và independent reproduction

| Suite | Original implementation run | Independent fresh run |
|---|---|---|
| Python | 182 passed | 182 passed |
| Spark/Iceberg Batch | 93 passed | 93 passed |
| Streaming Spark | 58 passed | 58 passed |
| Silver E2E | 49 checks passed | 49 checks passed |

Cả hai nhóm: zero failures/errors/skips. Không cộng hai nhóm thành một test count.
Independent E2E dùng project riêng `citibike-bat12-independent-20261210-itest`.
Reviewer còn parse độc lập 17 source records, kiểm tra bốn publication captures;
Python `zoneinfo` fold/roundtrip xác minh 32 Silver rows
về local timestamps, UTC microseconds, start_date/start_hour và validity.

## Acceptance criteria breakdown

| # | Criterion | Kết quả được kiểm tra | Status |
|---|---|---|---|
| 1 | Uniqueness | Một Silver row cho mỗi usable clean ride_id; duplicate gate từ chối output sai | PASS |
| 2 | Identifiers và NULL policy | Missing/blank ride_id được đếm; NULL station IDs và abnormal trips được giữ | PASS |
| 3 | Exact duplicates và legitimate trips | Dedup đúng source payload, không gộp ride IDs khác nhau | PASS |
| 4 | Conflicts và audit | Đủ mọi occurrence, fields, resolution, timestamp và hash gắn đúng logical CSV position | PASS |
| 5 | Timezone/DST/duration | America/New_York, cả hai endpoints, microsecond boundaries, không đoán UTC | PASS |
| 6 | Rerun idempotency | Ba exact-input Bronze→Silver runs; business content không đổi | PASS |
| 7 | Reconciliation | 17 = 8 Silver + 1 clean duplicate + 7 conflict occurrences + 1 missing key | PASS |
| 8 | Publication/recovery/refusal | Actual SIGKILL → PARTIAL → COMPLETE; refused run giữ nguyên publication | PASS |
| 9 | Downstream readiness | Trino đọc đúng timestamp types/values, audit và shared run marks | PASS |

## Ten adversarial negative controls

| Corruption | Actual result |
|---|---|
| equal-count key substitution | DETECTED |
| equal-count duplicate | DETECTED |
| wrong Silver hash | DETECTED |
| lost exact conflict occurrence | DETECTED |
| swapped position/hash | DETECTED |
| physical instead of logical row | DETECTED |
| missing conflict fields | DETECTED |
| wrong audit resolution | DETECTED |
| missing audit timestamp | DETECTED |
| equal-count audit replacement | DETECTED |

Đây là mười controls của independent review, khác với sáu corruption scenarios
trong acceptance test hiện có. Không thêm hoặc thay đổi executable tests khi finalize.

## P3 evidence hygiene và resolution

Finding không chặn acceptance: 101 evidence files / 2,881,591 bytes chứa verbose
engine logs, intermediate attempts và duplicate captures. Retention plan khuyến nghị
35 original files / 425,280 bytes, trước khi cập nhật metadata curation.

Đã archive **toàn bộ 101 files** ngoài repository, xác minh ZIP CRC và SHA-256 của
từng member trước khi loại 66 redundant files khỏi candidate. Giữ đúng 35 files theo
plan, cập nhật README, evidence references, manifest và inventory. Raw results/logs
được giữ nguyên; chỉ metadata/documentation về retention được cập nhật. Historical
attempts vẫn đầy đủ trong ZIP. [Evidence index](evidence/bat12/2026-12-10/README.md).

Archive: `bat12-original-evidence-2026-12-10.zip`; SHA-256 `f5a03459fa5240eb43fb0431f35652e71d3333537159bcb0abd77118a13f1d14`.
Durable local location: `D:/Citibike/bat12-finalization/archive/`.
Independent raw workspace vẫn ở `D:/Citibike/bat12-independent-review/`; không commit
workspace, docker config, caches hoặc toàn bộ raw rerun logs vào repository.

## Provenance của external review artifacts

Các hash sau cho phép đối chiếu khi nhận external artifacts; đây là provenance,
không phải đường dẫn cần có để chạy repo. Full before/after inventories được giữ
ở review workspace, không được sao chép toàn bộ vào Git.

```json
{
  "identity.json": "0bcd27bb998ca7bf6cfa669893d68f93ec1354620019c7521317b57f30baf032",
  "before.json": "f705691c1609314f0c1eec1640b948ce970709f663dbfe81f25a599ff66785e3",
  "after.json": "f705691c1609314f0c1eec1640b948ce970709f663dbfe81f25a599ff66785e3",
  "candidate.diff": "fa6fd4928d561a1826d80f57979eea7b541a825b025f9d1a95b4bc5c57d5e514",
  "unit.json": "ff304369349f2d20af6307377d07df7d6d0b77c8fa2171ba42bb0e86dbd022c8",
  "batch.json": "666a69158baac2e49ecd32e852c233d4fbeff5b23da5df4b297ebc2b8bd13b89",
  "streaming.json": "381abd30be38aa47d259a23a7f461b94fb59cda4388e8450ff96c3d6425545d7",
  "e2e/run.txt": "97710e1d940540e8e409d4ba7cab31fb8def0d10875f14dd856b3edb88c83449",
  "e2e/execution.json": "0e6cd8a794b12ba300cb63efe5c18047ecde2dd18f8d3bf15bb04005d4aea569",
  "evidence-inspection.json": "fb30cd2d232cc5f02ec7f968ebfca094a870c41ebe74211f49c134798fec632d",
  "capture-time-check.json": "295b2d1033325da5f356e3d873452a5e5d809d4f77d61d1309de3089f71e1cac"
}
```

## Reproduce và remaining gates

Portable test/E2E commands: [handover](bat12-handover.md#cách-chạy).
Raw JSON argv ghi đúng historical host paths; dùng `$PWD` trong handover để tái hiện
trên checkout khác. Không cần external review workspace để chạy acceptance suite.

Downstream: một Silver writer; không overlapping downstream batch; chỉ chạy sau
Silver exit 0 **AND** status exit 0 (`COMPLETE`). Không có cross-table atomicity
cho live readers trong lúc publish. Full-scale #28, 35M-row capacity/Jan–Oct coverage,
legacy dev migration, dbt và Airflow không nằm trong acceptance này. Hosted CI và
Project Owner approval vẫn là các gate độc lập; không merge trong finalization.
