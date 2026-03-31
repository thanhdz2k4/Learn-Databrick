# Quality Rules - Module 01 (POS Transactions)

## 1) Mục tiêu chất lượng dữ liệu
- Đảm bảo dữ liệu giao dịch đủ sạch để tính doanh thu ngày.
- Phát hiện lỗi sớm để không đẩy dữ liệu sai lên dashboard.

## 2) Bộ quy tắc kiểm tra

| Rule ID | Rule | Ngưỡng pass | Mức độ | Hành động khi fail |
| --- | --- | --- | --- | --- |
| QR-01 | `transaction_id` không được null | 100% bản ghi hợp lệ | Critical | Fail pipeline ngay, gửi cảnh báo cho on-call |
| QR-02 | Tỷ lệ `transaction_id` trùng | < 0.1% | Major | Vẫn cho chạy cleaning, tạo ticket kiểm tra nguồn POS |
| QR-03 | `quantity > 0` | >= 99.5% bản ghi hợp lệ | Critical | Fail pipeline nếu vượt ngưỡng lỗi |
| QR-04 | `unit_price >= 0` | >= 99.9% bản ghi hợp lệ | Critical | Fail pipeline, cô lập partition lỗi |
| QR-05 | `discount_pct` trong [0, 1] | >= 99.9% bản ghi hợp lệ | Major | Loại bản ghi vi phạm, cảnh báo data owner |
| QR-06 | Freshness dữ liệu POS | Có dữ liệu ngày D trước 06:30 ngày D+1 | Critical | Gắn cờ trễ SLA, thông báo stakeholder |
| QR-07 | Khớp tổng số dòng Bronze -> Silver sau lọc | Chênh lệch hợp lệ theo quy tắc lọc | Major | Nếu lệch bất thường (>2%) thì fail và điều tra |

## 3) Quy trình phản ứng sự cố
1. Nhận cảnh báo từ quality check.
2. Xác định rule vi phạm và phạm vi ảnh hưởng (cửa hàng, ngày, nguồn).
3. Quyết định:
- Fail pipeline (với Critical).
- Cho chạy có điều kiện + gắn cờ dữ liệu (với Major).
4. Tạo incident ticket và thông báo:
- Data Engineer on-call
- Data Owner
- Nhóm BI (nếu ảnh hưởng dashboard)
5. Backfill dữ liệu sau khi root cause được xử lý.

## 4) Tần suất kiểm tra
- Kiểm tra tại bước Silver: mỗi lần ingest.
- Kiểm tra tại bước Gold: trước khi publish dashboard.
- Tổng hợp báo cáo chất lượng: 1 lần/ngày.
