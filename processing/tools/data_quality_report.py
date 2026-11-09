"""Đo định lượng chất lượng dữ liệu thu thập thô (trước khi Spark xử lý): thiếu, ngoài khoảng,
tần suất báo cáo khác nhau giữa các trạm. Dùng để viết docs/data_quality.md.

Đọc trực tiếp data/history/ (không cần Docker/Spark/Cassandra). Ngưỡng hợp lệ lấy từ
processing/common/config.py — cùng ngưỡng mà pipeline Spark thật đang dùng.

    python processing/tools/data_quality_report.py [--base data/history]
"""
import argparse
import glob
import json
import os
import sys
from collections import Counter, defaultdict

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common.config import POLLUTANT_RANGES, WEATHER_RANGES  # noqa: E402

WEATHER_VAR_MAP = {
    "temperature_2m": "temperature",
    "relative_humidity_2m": "humidity",
    "wind_speed_10m": None,  # gốc km/h, ngưỡng WEATHER_RANGES["wind_speed"] tính theo m/s -> bỏ qua ở đây
    "precipitation": "precipitation",
    "surface_pressure": "pressure",
}


def report_openaq(base: str) -> None:
    files = sorted(glob.glob(f"{base}/openaq/locationid=*/year=*/*.csv.gz"))
    print(f"\n=== OpenAQ ({len(files)} file) ===")
    if not files:
        print("Không tìm thấy file; tải data/history theo processing/README.md trước.")
        return

    dfs = []
    total_rows = 0
    missing_neg = 0
    out_of_range = Counter()
    param_counts = Counter()
    for f in files:
        df = pd.read_csv(f, compression="gzip", encoding="utf-8")
        total_rows += len(df)
        param_counts.update(df["parameter"].value_counts().to_dict())
        missing_neg += int((df["value"] < 0).sum())
        for p, (lo, hi) in POLLUTANT_RANGES.items():
            sub = df[(df["parameter"] == p) & (df["value"] >= 0) & ((df["value"] < lo) | (df["value"] > hi))]
            out_of_range[p] += len(sub)
        dfs.append(df[["location_id", "location", "datetime", "parameter", "value"]])

    print(f"Tổng số dòng: {total_rows}")
    print(f"Thiếu (-999/âm): {missing_neg} ({100 * missing_neg / total_rows:.3f}%)")
    print("Ngoài khoảng hợp lệ (dương nhưng vượt POLLUTANT_RANGES):")
    for p, c in out_of_range.items():
        print(f"  {p}: {c}")
    print(f"Phân bố thông số (top 10): {param_counts.most_common(10)}")

    all_df = pd.concat(dfs, ignore_index=True)
    all_df["datetime"] = pd.to_datetime(all_df["datetime"], utc=True, errors="coerce")
    freq_buckets = Counter()
    for _loc, g in all_df.groupby("location_id"):
        times = pd.Series(g["datetime"].dropna().sort_values().unique())
        if len(times) < 2:
            continue
        median_min = times.diff().dropna().median().total_seconds() / 60
        freq_buckets[round(median_min)] += 1
    print(f"Tần suất báo cáo trung vị theo trạm (phút -> số trạm): {dict(sorted(freq_buckets.items()))}")


def report_openmeteo_weather(base: str) -> None:
    files = sorted(glob.glob(f"{base}/openmeteo/weather/point=*/year=*.json"))
    print(f"\n=== Open-Meteo weather ({len(files)} file) ===")
    if not files:
        print("Không tìm thấy file.")
        return

    total_hours = 0
    nulls = defaultdict(int)
    violations = defaultdict(int)
    for f in files:
        with open(f, encoding="utf-8") as fh:
            d = json.load(fh)
        h = d["hourly"]
        total_hours += len(h["time"])
        for raw_var, range_key in WEATHER_VAR_MAP.items():
            if range_key is None:
                continue
            lo, hi = WEATHER_RANGES[range_key]
            for v in h.get(raw_var, []):
                if v is None:
                    nulls[raw_var] += 1
                elif not (lo <= v <= hi):
                    violations[raw_var] += 1

    print(f"Tổng giờ-điểm: {total_hours}")
    print(f"Thiếu (null): {dict(nulls)}")
    print(f"Ngoài khoảng hợp lệ: {dict(violations)}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base", default="data/history")
    a = ap.parse_args()
    report_openaq(a.base)
    report_openmeteo_weather(a.base)
