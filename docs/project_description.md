# Project Description

> Bám sát đúng khung đề bài môn **Big Data Integration and Processing** (slide "Project description"):
> Title → Data sources → Requirements/Functions (Collecting data, Storage requirement, Processing/analysis).
> Đây là trang tổng hợp 1 trang; mỗi mục trỏ sang chương chi tiết tương ứng (đã viết đầy đủ, có số liệu đo
> thật) thay vì lặp lại nội dung.

## Title

**Giám sát và dự báo chất lượng không khí Hà Nội & TP.HCM** (Direction 1: xây dựng kiến trúc big data có
tính năng tích hợp và xử lý dữ liệu — dashboard phân tích tổng quan + phân tích dữ liệu tìm quy luật ẩn +
thu thập dữ liệu đạt 3V). Kế hoạch phân công chi tiết: [`docs/PLAN.md`](PLAN.md).

## Data sources

| Nguồn | Loại dữ liệu | Cách lấy |
|---|---|---|
| AQICN (`api.waqi.info`) | AQI + chỉ số con PM2.5/PM10 theo trạm, real-time | Gọi REST API 10 phút/lần (`ingestion/producer.py`) |
| OpenAQ | Nồng độ chất ô nhiễm theo trạm, lịch sử 2021–10/2026 + real-time | Tải archive S3 (lịch sử) + REST API (real-time) |
| Open-Meteo | Thời tiết + chất lượng không khí mô hình CAMS, 63 tỉnh/thành | REST API (Forecast + Historical) |

Chi tiết trường dữ liệu, đường dẫn tải, kích thước từng nguồn: [`docs/data_3v.md`](data_3v.md) mục 1–2.

## Requirements/Functions

### 1. Collecting data

**Mô tả dữ liệu thu được** (đặc điểm chính: AQI, PM2.5/PM10/O3/NO2/SO2/CO, nhiệt độ, độ ẩm, gió, mưa, áp
suất, theo trạm/giờ, gắn `city`/`station_id`/`timestamp`): [`docs/data_contract.md`](data_contract.md).
Quy mô thật: 6.762.488 bản ghi thô (273 MB), xem mục Storage bên dưới.

**Vấn đề/thách thức xác định được** (đo định lượng trên dữ liệu thật, không phải liệt kê lý thuyết) —
chi tiết đầy đủ: [`docs/data_quality.md`](data_quality.md):

| Loại vấn đề | Tóm tắt |
|---|---|
| **Missing data** | `-999` của OpenAQ = thiếu, chiếm 0,785% tổng số dòng; tập trung ở TP.HCM (không trạm đo hợp lệ 01–11/2024) và Hà Nội 2022 (~35% số giờ) |
| **Dữ liệu ngoài khoảng (out of range)** | 2.223 dòng PM2.5 vượt ngưỡng 500 µg/m³ (2 trạm lỗi cảm biến cụ thể, một trạm kẹt ở giá trị 985 lặp 2.175 lần); 7.655 giờ áp suất dưới ngưỡng (phát hiện: ngưỡng hơi chặt cho tỉnh miền núi) |
| **Irregular data structure** | 3 định dạng file khác nhau (CSV dài, JSON cột, JSON lồng nhau real-time); tần suất báo cáo khác nhau giữa các trạm (60 phút / 5 phút / ~1 phút); lẫn thông số không phải chất ô nhiễm khối lượng (đếm hạt, cảm biến nhiệt độ) trong cùng bảng OpenAQ |
| **Heterogeneity** | 3 nguồn khác hệ thống/schema/ngữ nghĩa; trạm vật lý trùng giữa AQICN và OpenAQ với 2 mã khác nhau (xử lý bằng Entity Resolution); số đo thật vs số mô hình CAMS không thể trộn (tương quan chỉ 0,49/0,23) |

Đối chiếu sâu hơn với lý thuyết heterogeneity/schema alignment/record linkage của môn học:
[`docs/data_integration_concepts.md`](data_integration_concepts.md).

### 2. Storage requirement

| Giai đoạn | Nơi lưu | Khối lượng thật |
|---|---|---|
| Dữ liệu thô | MinIO (`raw/`, `history/`) | 273,4 MB, 804 file, 6.762.488 bản ghi |
| Dữ liệu đã xử lý | Cassandra (`measurements`, `weather_hourly`, `daily_agg`, `alerts`, `forecasts`) | 2.102.033 + 2.761.266 + 2.034.899 + 37.109 dòng |
| Bảng xuất cho ML | File CSV/Parquet | 2.774.442 dòng (thành phố-giờ, 63 tỉnh/thành) |

Số liệu đầy đủ (3V: Volume/Velocity/Variety): [`docs/data_3v.md`](data_3v.md) mục 3.

### 3. Processing/analysis

| Yêu cầu | Đáp ứng bằng |
|---|---|
| Thống kê (ví dụ: trung bình theo khoảng thời gian) | `daily_agg` (giờ/ngày/tháng/mùa), tính bằng Spark batch/streaming — [`docs/processing.md`](processing.md) |
| Dự báo (ví dụ: dự báo giá) | XGBoost dự báo AQI +24h, so sánh với baseline persistence, đánh giá MAE/RMSE/R² — [`docs/analysis_ml.md`](analysis_ml.md) |
| Khám phá quy luật ẩn trong dữ liệu | Tương quan AQI–thời tiết, chu kỳ giờ/tuần/mùa, so sánh Hà Nội/TP.HCM/63 tỉnh-thành — [`docs/analysis_ml.md`](analysis_ml.md) mục 2–4 |
| Dashboard trực quan | Grafana: bản đồ trạm, AQI hiện tại, xu hướng theo giờ, bảng cảnh báo, dự báo so với thực tế — [`README.md`](../README.md) mục "Dashboard Grafana" |
| Sinh cảnh báo | `alerts` khi AQI đo tại trạm > 150 (US AQI, mức Unhealthy) — [`docs/processing.md`](processing.md) mục 6 |

## Kiến trúc hệ thống (how it's built)

Kafka (real-time) + MinIO (dữ liệu thô) + Spark (streaming + batch) + Cassandra (dữ liệu đã xử lý) +
Grafana (dashboard) + XGBoost (dự báo). Sơ đồ, lý do chọn công nghệ, cách triển khai:
[`docs/architecture.md`](architecture.md).
