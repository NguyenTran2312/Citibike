# AIR-01 — Project Owner decision record: D12

**D12: ACCEPTED / CLOSED by explicit Project Owner instruction, 2026-12-19.**
**D11: PENDING. PR #51 remains on merge hold. AIR-02 remains stopped.**

## Authorization

Project Owner instruction in this session:

> Tôi chấp thuận đóng D12 và cho phép xác minh, khắc phục R1 của D11 trong phạm vi AIR-01. Giữ D11 pending đến khi có evidence đạt review. Chưa commit/push, merge PR #51 hoặc tiếp tục AIR-02; trình candidate mới để phê duyệt.

This record implements that decision locally in the new candidate. It does not publish a GitHub decision/comment, change the draft PR, grant merge authority or accept the R1 remediation candidate in advance. Historical accepted checkout/evidence and PR snapshot text remain unchanged.

## D12 accepted wording

*(remediation F1/F2)* Fail closed: trạng thái Docker không xác định không bao giờ được coi là "không có container". Nó chặn launch và không bao giờ xác nhận đã dừng; không lỗi nào thoát ra thành traceback

## Basis and limits

Accepted source baseline: `8480626a1049561d7c9ac0a08b0efd9aa29e7ea3`; pre-commit 447-file identity `a4e745baebd54b788ae9ed9435a7fb2fd16a6fd18f11aa669204b86891e61e80`.

Evidence: [ADR/operating boundary](https://github.com/NguyenTran2312/Citibike/blob/8480626a1049561d7c9ac0a08b0efd9aa29e7ea3/docs/air01-job-launch.md), [curated evidence](https://github.com/NguyenTran2312/Citibike/blob/8480626a1049561d7c9ac0a08b0efd9aa29e7ea3/docs/evidence/air01/2026-12-18/README.md), and local decision/merge-readiness review dated 2026-12-19.

D12 basis includes Docker absent/unknown separation, C02/C04–C08, real private-daemon frozen/down/recovery D1–D9, structured exit 65/68, and focused tests. Historical full AIR-01 acceptance remains 135 PASS/0 FAIL. The current readiness review also ran 87 focused tests successfully; these are separate executions, not added as unique coverage.

Scope: single Docker host, one scheduler, shared launcher configuration and launcher-mediated jobs. Docker socket remains root-equivalent. A broken daemon may prevent stopping a job; uncertainty must block new writers and require recovery. This is not multi-host locking, protection from privileged manual submissions or a proof of all possible runtime failures.

R1 is an additional D11 start-exclusion issue; D12 closure does not waive it. D11 can only be closed after evidence passes review and Owner authorization. New executable changes must reverify applicable D12 behavior.
