# 05 - Data Modeling: Data Vault 2.0 và Kimball

## Mục tiêu module
- Biết chọn grain trước khi vẽ model.
- Hiểu mô hình Kimball cho lớp BI/analytics.
- Hiểu Data Vault 2.0 cho lõi doanh nghiệp cần lịch sử và audit.
- Biết cách kết hợp Data Vault 2.0 + Kimball trong cùng hệ thống.

## Tư duy "grain first"
Trước khi tạo fact table, phải trả lời:
- 1 dòng fact đại diện cho sự kiện gì?
- Theo transaction, theo ngày, hay theo user-session?

Nếu grain mơ hồ, toàn bộ metric phía sau dễ sai.

## Kimball cơ bản
Thành phần:
- Fact table: chứa metric và khóa liên kết.
- Dimension table: mô tả bối cảnh (khách hàng, sản phẩm, thời gian...).
- Star schema: 1 fact trung tâm + nhiều dimension xung quanh.

## Các loại fact thường dùng
- Transaction fact.
- Snapshot fact.
- Accumulating snapshot fact.

## SCD trong Kimball
| Loại | Cách lưu lịch sử | Khi dùng |
| --- | --- | --- |
| SCD1 | Ghi đè | Không cần lịch sử |
| SCD2 | Thêm dòng mới + `valid_from`/`valid_to` | Cần truy vết lịch sử |
| SCD3 | Thêm cột giá trị cũ | Chỉ cần lịch sử ngắn |

## Data Vault 2.0 tóm tắt
Thành phần:
- Hub: business key ổn định.
- Link: liên kết giữa các hub.
- Satellite: thuộc tính thay đổi theo thời gian + metadata.

Điểm mạnh:
- Hấp thụ thay đổi schema tốt khi có nhiều nguồn.
- Giữ lịch sử chi tiết, audit tốt.
- Tách business key và context rõ ràng.

Điểm cần lưu ý:
- Không thân thiện trực tiếp với BI end-user.
- Cần thêm lớp business mart để tiêu thụ.

## Kết hợp Data Vault 2.0 + Kimball (khuyến nghị doanh nghiệp)
Luồng điển hình:
1. Raw/Staging: ingest dữ liệu nguồn.
2. Core Vault: Hub/Link/Satellite để giữ lịch sử chuẩn.
3. Information Mart (Kimball): tạo fact/dimension phục vụ BI.

Lợi ích:
- Vừa giữ lịch sử và audit (Data Vault).
- Vừa truy vấn dễ, nhanh cho nghiệp vụ (Kimball).

## Khi nào ưu tiên mô hình nào
| Điều kiện | Ưu tiên |
| --- | --- |
| Team BI cần nhanh, câu hỏi kinh doanh rõ | Kimball |
| Nhiều nguồn, thay đổi liên tục, cần audit mạnh | Data Vault 2.0 |
| Doanh nghiệp lớn, vừa cần audit vừa cần BI tự phục vụ | Data Vault 2.0 + Kimball |

## Bài tập trên lớp
Đề bài: Hệ thống bán lẻ có dữ liệu đơn hàng, khách hàng, sản phẩm, cửa hàng.
1. Định nghĩa grain cho `fact_sales`.
2. Vẽ star schema cho báo cáo doanh thu.
3. Chọn 1 dimension cần SCD2 và giải thích.
4. Thiết kế Hub/Link/Satellite cho cùng bài toán.
5. Mô tả cách đổ từ Core Vault sang Data Mart Kimball.

## Output học sinh phải nộp
- Sơ đồ model Kimball (star schema).
- Sơ đồ model Data Vault 2.0 (hub/link/satellite).
- Decision note: vì sao kết hợp 2 lớp, và trade-off.
