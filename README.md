# AQI Big Data — Giám sát và dự báo chất lượng không khí Hà Nội & TP.HCM

Hệ thống thu thập, xử lý và dự báo chất lượng không khí theo thời gian thực cho
Hà Nội và TP.HCM. Xem kế hoạch chi tiết (phân công, timeline, outcome) tại
[`docs/PLAN.md`](docs/PLAN.md).

> **Project Description (bám sát đúng khung đề bài môn học — Title / Data sources / Requirements:
> Collecting data, Storage requirement, Processing-analysis):** **[`docs/project_description.md`](docs/project_description.md)**.

> **Chất lượng dữ liệu thu thập (yêu cầu đề bài "Collecting data: identify problems/challenges — missing
> data, irregular data structure, heterogeneity"):** đo định lượng trên dữ liệu thật — tỷ lệ thiếu, dữ liệu
> ngoài khoảng hợp lệ (kèm ví dụ trạm lỗi cảm biến cụ thể), tần suất báo cáo khác nhau giữa các trạm, cấu
> trúc/đơn vị/múi giờ không đồng nhất giữa 3 nguồn — xem **[`docs/data_quality.md`](docs/data_quality.md)**.
>
> **Áp dụng kiến thức môn Tích hợp Dữ liệu Lớn:** project hợp nhất 3 nguồn không đồng nhất (AQICN, OpenAQ,
> Open-Meteo) thành một schema chung. Đối chiếu từng khái niệm đã học (6 mức heterogeneity, kiến trúc
> Warehousing vs Virtual, Schema Alignment theo GAV, Record Linkage/Entity Resolution, Sources Selection)
> với code thật trong project, kèm trích dẫn file/dòng cụ thể: **[`docs/data_integration_concepts.md`](docs/data_integration_concepts.md)**.

## Kiến trúc

```
AQICN / Open-Meteo API ──► Kafka (aqi_raw, weather_raw) ──► Spark Structured Streaming ──┐
                                      │                                                   ├──► Cassandra (measurements, daily_agg, alerts, forecasts) ──► Grafana
OpenAQ lịch sử / Open-Meteo Historical ──► MinIO (raw/, history/) ──► Spark batch ────────┘
                                                                            │
                                                                            └──► ml/ (XGBoost) ──► forecasts
```

- **Kafka** (KRaft, không cần Zookeeper): hàng đợi dữ liệu thô real-time.
- **MinIO**: data lake cho dữ liệu thô (bucket `raw`) và dữ liệu lịch sử (bucket `history`).
- **Spark**: xử lý streaming (từ Kafka) và batch (từ MinIO), ghi vào Cassandra.
- **Cassandra**: lưu dữ liệu đã làm sạch/tổng hợp/cảnh báo/dự báo.
- **Grafana**: dashboard, đọc trực tiếp từ Cassandra qua plugin `hadesarchitect-cassandra-datasource`.

## Cấu trúc thư mục

```
infra/        docker-compose.yml, script khởi tạo Kafka/MinIO/Cassandra, provisioning Grafana
ingestion/    producer (gọi API -> Kafka), consumer (Kafka -> MinIO), historical (tải dữ liệu quá khứ)
processing/   job Spark streaming và batch
ml/           notebook khám phá dữ liệu, huấn luyện XGBoost, script dự báo định kỳ
docs/         báo cáo theo chương + kế hoạch gốc
```

## Chạy hệ thống

Yêu cầu: Docker + Docker Compose. Toàn bộ hạ tầng chạy bằng một file duy nhất.

```bash
cp .env.example .env     # chỉnh sửa nếu cần (API key, mật khẩu)
docker compose up -d
```

Các container `*-init` (`kafka-init`, `minio-init`, `cassandra-init`) chạy một lần để
tạo topic Kafka, bucket MinIO và schema Cassandra, sau đó tự thoát (exit code 0 là bình thường).

Kiểm tra trạng thái:

```bash
docker compose ps
```

### Các cổng dịch vụ

| Dịch vụ | URL | Ghi chú |
|---|---|---|
| Kafka (bên ngoài host) | `localhost:9094` | listener `EXTERNAL` |
| Spark master UI | http://localhost:8080 | |
| Spark worker UI | http://localhost:8081 | |
| MinIO API | http://localhost:9000 | |
| MinIO Console | http://localhost:9001 | đăng nhập bằng `MINIO_ROOT_USER`/`MINIO_ROOT_PASSWORD` trong `.env` |
| Cassandra | `localhost:9042` | |
| Grafana | http://localhost:3000 | đăng nhập bằng `GRAFANA_ADMIN_USER`/`GRAFANA_ADMIN_PASSWORD` |

### Dừng / dọn dẹp

```bash
docker compose down            # dừng, giữ lại volume (dữ liệu)
docker compose down -v         # dừng và xóa toàn bộ dữ liệu (Kafka/MinIO/Cassandra/Grafana)
```

### Chạy thử toàn bộ pipeline (hạ tầng + dữ liệu + job Spark)

```bash
docker compose -f docker-compose.demo.yml up -d
```

Một lệnh dựng hạ tầng, nạp dữ liệu mẫu (lịch sử vào MinIO, real-time vào Kafka) và chạy các job xử lý của C.
Dùng image còn tải được sau khi Bitnami và MinIO gỡ image khỏi Docker Hub. Chi tiết, cách kiểm tra kết quả và
xử lý lỗi: [`processing/README.md`](processing/README.md).

Cùng lệnh này còn chạy 3 service luôn bật (`restart: unless-stopped`), không cần mở terminal trên máy host:

| Service | Việc làm |
|---|---|
| `producer` | Làm mới danh sách trạm OpenAQ (`history_openaq.py find`), rồi gọi AQICN/OpenAQ/Open-Meteo 10 phút/lần → Kafka |
| `consumer` | Kafka → MinIO bucket `raw` (5 phút/lần hoặc 500 bản ghi) |
| `ml-predict` | `ml/serving/predict.py --every-minutes 60`: dự báo AQI +24h mỗi giờ → bảng `forecasts` |

`producer` cần `AQICN_API_TOKEN` và `OPENAQ_API_KEY` trong `.env` (để trống thì chỉ còn Open-Meteo). Chỉ để **một**
producer chạy trên một Kafka, nếu không dữ liệu bị nhân đôi.

Với volume còn từ trước, nên chạy `docker compose -f docker-compose.demo.yml up -d --no-deps producer consumer ml-predict`
để không chạy lại `seed`/`job-history` (nạp lại toàn bộ lịch sử ~8 phút).

## Schema Cassandra

Schema nằm ở [`infra/cassandra/schema.cql`](infra/cassandra/schema.cql): bảng `measurements`,
`weather_hourly`, `daily_agg`, `alerts`, `forecasts`. Ý nghĩa từng cột, đơn vị và cách đọc (cho D và A):
[`docs/data_contract.md`](docs/data_contract.md). Sau khi chỉnh schema, áp dụng lại bằng:

```bash
docker compose restart cassandra-init
docker compose logs -f cassandra-init
```

`CREATE TABLE IF NOT EXISTS` không sửa bảng đã có: khi đổi khóa chính hoặc thêm cột, xóa keyspace cũ trước
(`docker compose exec cassandra cqlsh -e "DROP KEYSPACE aqi"`), hoặc `docker compose down -v`.

## Dashboard Grafana

Dashboard "AQI Hà Nội & TP.HCM - Tổng quan" tự nạp khi Grafana khởi động (provisioning), gồm 7 panel:
bản đồ vị trí trạm, AQI hiện tại mỗi thành phố (số lớn), bảng giá trị mới nhất 4 trạm AQICN Hà Nội, xu hướng
AQI theo giờ so sánh 2 thành phố, bảng cảnh báo, và dự báo so với thực tế. File gốc:
[`infra/grafana/dashboards/aqi-overview.json`](infra/grafana/dashboards/aqi-overview.json).

Hai panel đường ("Xu hướng AQI theo giờ", "Dự báo so với thực tế") lọc theo khung thời gian đang chọn trên Grafana
bằng macro `$__timeFrom` / `$__timeTo` của plugin Cassandra (dạng không có ngoặc; `$__timeFrom()` báo lỗi cú pháp),
kèm `ORDER BY ... ASC` vì plugin trả sai thứ tự khi `DESC LIMIT` lớn. Chọn khung bất kỳ từ 2021 đến nay đều xem
được, nhưng nên giữ ≤ 1 tháng: plugin trả mỗi dòng thành một frame nên khung dài tải chậm. Hai điểm cách nhau quá
2 giờ không được nối, nên khoảng không có dữ liệu hiện thành chỗ trống. Khung mặc định là `now-7d` đến `now+1d`
để thấy dự báo của 24 giờ tới. Các panel còn lại (AQI hiện tại, bảng trạm, cảnh báo) vẫn dùng `DESC LIMIT N` cố định.

Bản đồ trạm lấy tọa độ từ datasource TestData (`infra/grafana/provisioning/datasources/testdata.yml`, nội dung
CSV sinh từ `processing/reference/stations.csv`) vì Cassandra không lưu tọa độ trạm. Nền bản đồ là ArcGIS: máy chủ
OpenStreetMap không truy cập được từ một số mạng, CARTO yêu cầu API key.

Nếu panel nào hiện "No data" hoặc lỗi query sau khi Grafana mở lên lần đầu: mở panel đó → Edit → kiểm tra ô
CQL có hiển thị đúng không (field `query`/`target` trong JSON — tùy phiên bản plugin đọc field nào); nếu
trống, dán lại câu CQL trong mô tả panel (icon (i) ở góc) vào ô query. Đường dự báo trong panel "Dự báo so với
thực tế" chỉ có từ lúc `ml-predict` bắt đầu chạy, và mỗi điểm nằm ở 24 giờ sau lúc dự báo; dự báo giai đoạn test
10–12/2025 (`model_name` hậu tố `_backtest`) do `ml/serving/backfill_forecasts.py` ghi.
