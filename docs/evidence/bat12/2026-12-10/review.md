# Independent review

Review được thực hiện read-only trên toàn bộ thay đổi BAT-12 bằng fresh reviewer
context theo skill `requesting-code-review`. Reviewer không chạy Docker/tests
và không tự xác nhận kết quả E2E.

Một P2/Important được phát hiện: bản oracle đầu so audit hashes và logical
positions riêng, nên hoán đổi hash giữa X1 records 3 và 5 vẫn pass. Negative
regression đã chạy thật và fail với `AssertionError not raised`; sau khi so tuple
đầy đủ `(ride_id, record_hash, source_month, source_file, row_number)`, cùng test
pass. Source payload hash được tính độc lập từ Bronze input với literal source
variant/position trong `FULL_AUDIT_SOURCES`.

Reviewer kiểm tra lại fix: P2 resolved by inspection, không làm yếu assertions;
không còn material finding trong phần fix. Red/green logs và kết quả whole-suite
rerun được lưu riêng. Không có production algorithm change.

Reviewer kiểm tra thêm `host_python` wrapper sau lỗi WSL cwd thực: giữ nguyên
exit status, arguments, stdin/heredoc và redirections; failed cd trả nonzero;
`-itest` guard và project/port/volume isolation không thay đổi. Không có material
finding trong delta này. Actual full E2E được executor chạy riêng và ghi logs.
