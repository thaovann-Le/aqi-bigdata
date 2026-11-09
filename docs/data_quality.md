# Chương: Chất lượng dữ liệu thu thập — thiếu, ngoài khoảng, không đồng nhất

> Đáp ứng trực tiếp yêu cầu của đề bài môn học (slide "Project description", mục "Collecting data"):
> *"describe data to be collected... identify problems/challenges (missing data, irregular data structure,
> heterogeneity…)"*. Số liệu trong chương này đo trực tiếp trên dữ liệu thật đã thu thập (`data/history/`,
> 2,1 triệu dòng OpenAQ + 2,76 triệu giờ Open-Meteo), không phải ước lượng — script đo nằm trong
> `processing/tools/data_quality_report.py`. Ngưỡng hợp lệ dùng để đánh giá lấy đúng từ
> `processing/common/config.py` (bảng `POLLUTANT_RANGES`/`WEATHER_RANGES`), tức là **ngưỡng thật đang chạy
> trong pipeline**, không phải ngưỡng chọn riêng cho báo cáo.

## 1. Dữ liệu thiếu (missing data)

OpenAQ dùng giá trị `-999.0` để biểu diễn "không có số đo" (không phải `null`), nên nếu không lọc sẽ bị tính
nhầm vào trung bình, kéo lệch kết quả.

| Chỉ số | Giá trị |
|---|---:|
| Tổng số dòng OpenAQ (toàn bộ lịch sử, 63 tỉnh/thành) | 2.120.130 |
| Số dòng có giá trị âm (`-999` hoặc tương tự) | 16.643 (0,785%) |
| Trong đó riêng PM2.5 | 14.649 |

Tỷ lệ thiếu **không đều giữa các trạm/giai đoạn** — đây mới là vấn đề thật, không phải con số tổng:

- **TP.HCM không có trạm đo hợp lệ 01/2024–11/2024**: trạm 7440 (Lãnh sự quán Mỹ) chỉ còn trả về `-999`
  từ 2024 đến khi ngừng hẳn; trạm thay thế (3276359, CMT8) chỉ bắt đầu có số liệu từ 19/11/2024. Khoảng
  10,5 tháng này TP.HCM chỉ có số liệu mô hình CAMS (`is_model=true`), không có số đo tại trạm.
- **Hà Nội 2022 chỉ phủ khoảng 35% số giờ** (trạm 7441 là nguồn duy nhất giai đoạn đó, hay gián đoạn).
- Nhiều trạm trong 63 tỉnh/thành chỉ có vài chục đến vài trăm dòng dữ liệu (ví dụ trạm 2161308 — Phạm Văn
  Đồng chỉ có 8 dòng trong toàn bộ lịch sử, trạm 2161322 — Võng La chỉ có 10 dòng) — không đủ để phân tích
  xu hướng, lý do loại các tỉnh ngoài Hà Nội/TP.HCM khỏi phân tích chính (xem `docs/analysis_ml.md` mục 1.1).
- **Open-Meteo (mô hình) không có giờ nào thiếu** (0/2.761.266 giờ null ở mọi biến thời tiết đo được) — vì
  đây là dữ liệu tái phân tích theo lưới, không phụ thuộc trạm vật lý nào còn hoạt động hay không. Đây là lý
  do project giữ cả số mô hình song song với số đo: số mô hình luôn có, bù cho khoảng trống của số đo thật,
  miễn là không trộn hai loại (cờ `is_model`, mục 4).

**Xử lý:** `processing/common/cleaning.py` chuyển mọi giá trị ngoài `POLLUTANT_RANGES`/`WEATHER_RANGES`
(bao gồm âm) thành `null` **trước** khi tính trung bình theo giờ, nên giờ nào toàn giá trị thiếu sẽ ra
`null` thay vì một số sai lệch do `-999` kéo xuống. Cột `record_count` trong `daily_agg` cho biết mỗi kỳ có
bao nhiêu giờ/trạm thực sự có dữ liệu, để người đọc dashboard biết khi nào đang nhìn vào khoảng thiếu.

## 2. Dữ liệu ngoài khoảng hợp lệ (out-of-range / anomalous)

### Chất ô nhiễm (OpenAQ)

| Thông số | Ngưỡng hợp lệ | Số dòng vi phạm (giá trị dương nhưng ngoài khoảng) |
|---|---|---:|
| PM2.5 | 0–500 µg/m³ | 2.223 |
| PM10 | 0–1000 µg/m³ | 10 |
| O3 | 0–800 µg/m³ | 4 |
| NO2 | 0–2000 µg/m³ | 4 |
| SO2 | 0–2000 µg/m³ | 8 |
| CO | 0–50000 µg/m³ | 4 |

Phần lớn vi phạm tập trung ở PM2.5 và đến từ 2 trạm cụ thể — minh họa đúng kiểu lỗi "cảm biến hỏng/báo sai"
thay vì nhiễu ngẫu nhiên rải rác:

- **Trạm 7440 (US Diplomatic Post, TP.HCM):** giá trị PM2.5 bị "đứng" ở đúng **985,0 µg/m³**, lặp lại
  **2.175 lần** trước khi trạm ngừng hẳn — giá trị không đổi qua nhiều ngày là dấu hiệu cảm biến lỗi/kẹt số,
  không phải ô nhiễm thật (985 µg/m³ liên tục là mức không thể xảy ra trong thực tế).
- **Trạm 2161306 (Minh Khai – Bắc Từ Liêm, Hà Nội):** 48 dòng PM2.5 từ 505 đến **4.987,8 µg/m³** — cao hơn
  ngưỡng tối đa của thang AQI (thực tế không khí tệ nhất ghi nhận trên thế giới cũng hiếm khi vượt 1.000
  µg/m³), gần như chắc chắn là lỗi đọc cảm biến tại các thời điểm đó.

Giá trị phổ biến nhất (sau khi loại `-999`) là 985,0 (2.175 lần — đúng trạm 7440 trên), tiếp theo mới là các
giá trị PM2.5 hợp lý (17, 20, 16 µg/m³ — vài nghìn lần mỗi giá trị) — cho thấy phần lớn dữ liệu thật sự sạch,
chỉ một số ít trạm/giai đoạn có lỗi tập trung, dễ xác định bằng ngưỡng cố định.

### Thời tiết (Open-Meteo)

| Biến | Ngưỡng hợp lệ | Số giờ-điểm vi phạm (trên 2.761.266 giờ-điểm) |
|---|---|---:|
| Nhiệt độ | −10 đến 50 °C | 0 |
| Độ ẩm | 0–100% | 0 |
| Gió | 0–60 m/s | 0 |
| Mưa | 0–300 mm | 0 |
| Áp suất bề mặt | 850–1100 hPa | 7.655 |

**Phát hiện khi đo thật:** toàn bộ 7.655 vi phạm áp suất đều nằm trong khoảng 842,7–849,9 hPa — chỉ thấp hơn
ngưỡng dưới (850 hPa) tối đa 7,3 hPa, không phải giá trị vô lý. Nguyên nhân nhiều khả năng là áp suất bề mặt
giảm theo độ cao ở một số tỉnh miền núi trong 63 điểm Open-Meteo (áp suất khí quyển giảm khoảng 1 hPa mỗi
8–10 m độ cao) — ngưỡng 850 hPa phù hợp với Hà Nội/TP.HCM (gần mực nước biển) nhưng hơi chặt cho địa hình cao
hơn. Đây là **hạn chế thật tìm thấy qua phân tích định lượng**, không phải lỗi dữ liệu: ngưỡng nên được nới
xuống khoảng 800 hPa nếu dùng áp suất của 63 tỉnh/thành cho phân tích (hiện 61 tỉnh ngoài Hà Nội/TP.HCM chỉ
dùng để tăng Volume và so sánh tương đối, không dùng cho mô hình dự báo, nên ảnh hưởng thực tế không lớn).

**Xử lý:** cùng cơ chế với mục 1 — giá trị ngoài khoảng (kể cả 985,0, 4.987,8, các giờ áp suất < 850) chuyển
thành `null` trước khi tính trung bình, không bị tính vào `daily_agg` hay dùng làm đặc trưng huấn luyện ML.

## 3. Cấu trúc dữ liệu không đồng nhất (irregular structure / heterogeneity)

| Khía cạnh | Biểu hiện thật | Xử lý |
|---|---|---|
| **Định dạng file khác nhau** | OpenAQ: CSV dạng dài (mỗi dòng 1 số đo 1 thông số); Open-Meteo: JSON dạng cột (mỗi biến 1 mảng dài theo `hourly.time`); real-time: JSON lồng nhau, mỗi nguồn một cấu trúc `payload` riêng | `processing/common/sources.py`: mỗi nguồn một hàm đọc riêng; Open-Meteo chuyển cột→dòng bằng `arrays_zip`+`explode` trước khi ghép |
| **Tần suất báo cáo khác nhau giữa các trạm OpenAQ** | Đo thật trên 50 trạm có dữ liệu: **41 trạm** báo theo giờ (median 60 phút/lần — đa số), **3 trạm** báo 5 phút/lần (4946811/4946812/4946813, tổng hơn 1,4 triệu dòng — chiếm phần lớn khối lượng dù chỉ 3/50 trạm), **6 trạm** báo gần như mỗi phút (median ~1 phút/lần, các trạm cảm biến giá rẻ ở TP.HCM) | Gộp mọi trạm về trung bình theo giờ trước khi ghép với thời tiết/tính AQI, để không có trạm nào có trọng số lớn hơn chỉ vì báo cáo dày hơn |
| **Lẫn loại thông số khác nhau trong cùng một nguồn** | Cùng bảng OpenAQ nhưng `parameter` không chỉ có 6 chất ô nhiễm (pm25/pm10/no2/so2/o3/co) mà còn có `pm1` (24.766 dòng), `relativehumidity` (24.766), `temperature` (24.766), `um003` — đếm hạt bụi, đơn vị particles/cm³ (24.766) — đến từ cùng cảm biến giá rẻ nhưng không phải nồng độ khối lượng | Chỉ giữ 6 thông số có đơn vị khối lượng (µg/m³); loại `pm1`/đếm hạt/nhiệt độ-độ ẩm cảm biến (đã có nguồn thời tiết riêng đáng tin hơn) |
| **Đơn vị khác nhau** | Gió Open-Meteo gốc là km/h, project cần m/s; đơn vị µg/m³ ghi 2 cách khác nhau tùy encoding file nguồn (`µg/m³` vs `μg/m³`, hai ký tự Unicode "micro" khác nhau trông giống hệt nhau) | Đổi gió km/h→m/s; nhận cả 2 cách viết ký tự µ khi lọc theo đơn vị |
| **Danh tính trạm trùng giữa 2 nguồn** | Cùng một trạm vật lý (ví dụ khu vực Minh Khai – Bắc Từ Liêm) xuất hiện ở cả AQICN và OpenAQ với 2 mã khác nhau — nếu không gộp, tính trung bình thành phố sẽ đếm trạm đó 2 lần | Entity Resolution theo khoảng cách địa lý (`processing/tools/build_reference.py`, ngưỡng 300 m) — phân tích chi tiết: `docs/data_integration_concepts.md` mục 4 |
| **Múi giờ biểu diễn khác nhau** | OpenAQ lịch sử có kèm múi giờ (`+07:00`); Open-Meteo lịch sử là giờ Việt Nam nhưng **không** kèm múi giờ; `fetched_at` real-time là UTC | Gán `Asia/Ho_Chi_Minh` khi đọc Open-Meteo lịch sử; phiên Spark đặt múi giờ VN cho mọi phép cắt giờ/ngày; lưu trữ tuyệt đối (UTC) trong Cassandra |
| **Số đo thật vs số mô hình bị trộn nếu không đánh dấu** | AQICN/OpenAQ là số đo tại trạm; Open-Meteo Air Quality là ước tính mô hình CAMS trên lưới — tương quan với số đo thật chỉ 0,49 (Hà Nội)/0,23 (TP.HCM) theo giờ (`docs/analysis_ml.md` mục 1.4), nên không thể dùng thay thế cho nhau | Cờ `is_model` + cột `data_basis` (`measured`/`model`) xuyên suốt từ `measurements` đến `daily_agg`; mọi tổng hợp/cảnh báo/huấn luyện ML đều lọc theo cờ này |

## 4. Tóm tắt

| Vấn đề | Mức độ đo được | Đã xử lý ở |
|---|---|---|
| Dữ liệu thiếu (`-999`) | 0,785% tổng số dòng OpenAQ, tập trung ở TP.HCM 01–11/2024 và Hà Nội 2022 | `processing/common/cleaning.py`, cột `record_count` trong `daily_agg` |
| Giá trị ngoài khoảng | 2.223 dòng PM2.5 (chủ yếu 2 trạm lỗi cảm biến), 7.655 giờ áp suất (ngưỡng hơi chặt cho vùng cao) | Cùng cơ chế trên — loại thành `null` trước khi tổng hợp |
| Tần suất báo cáo khác nhau | 41 trạm/giờ, 3 trạm/5 phút, 6 trạm/~1 phút | Gộp về trung bình giờ trước khi ghép |
| Tạp thông số trong cùng nguồn | 4 loại thông số không phải chất ô nhiễm khối lượng lẫn trong OpenAQ | Lọc theo đơn vị khối lượng |
| Múi giờ, đơn vị, trạm trùng | 3 nguồn, 3 cách biểu diễn thời gian khác nhau; trạm trùng giữa AQICN/OpenAQ | Chuẩn hóa múi giờ/đơn vị; Entity Resolution theo khoảng cách |
| Số đo vs số mô hình | Tương quan chỉ 0,49/0,23 — không thể trộn | Cờ `is_model`/`data_basis` |
