"""Stratified data ingestion and Phase 2 cleaning pipeline for HDFS."""

from __future__ import annotations

import csv
import re
import subprocess
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.spark_config import (
    HDFS_ANALYTICS_DIR,
    HDFS_CLEANED_DIR,
    HDFS_CLEANED_PATH,
    HDFS_RAW_PATH,
    load_meter_dataframe,
    load_small_csv,
)

ACORN_GROUPS: tuple[str, ...] = ("Affluent", "Comfortable", "Adversity")
MISSING_TOKENS: list[str] = ["", "NA", "N/A", "NaN", "null", "NULL", "Null", "None", "?", "-"]
_BLOCK_PATTERN = re.compile(r"^block_(\d+)$")


def _block_index(block_name: str) -> int:
    """Extract numeric index from a block name like 'block_12', or 10**9 if non-matching."""
    match = _BLOCK_PATTERN.match(block_name)
    return int(match.group(1)) if match else 10**9


def _normalize_block_name(raw_name: str) -> str:
    """Strip whitespace and optional '.csv' suffix from a block identifier."""
    cleaned = raw_name.strip()
    return cleaned[:-4] if cleaned.endswith(".csv") else cleaned


def _hdfs_dir_exists(hdfs_dir: str) -> bool:
    """Return True when the given HDFS path exists as a directory."""
    return subprocess.run(["hdfs", "dfs", "-test", "-d", hdfs_dir], check=False).returncode == 0


def _infer_selected_blocks_by_acorn(active_households: DataFrame) -> dict[str, list[str]]:
    """Reconstruct selected block names grouped by dominant Acorn_grouped from active households."""
    grouped: dict[str, list[str]] = {group: [] for group in ACORN_GROUPS}
    if "file" not in active_households.columns:
        return grouped

    block_counts: dict[str, Counter[str]] = defaultdict(Counter)
    rows = active_households.groupBy("file", "Acorn_grouped").count().collect()
    for row in rows:
        raw_file = row["file"]
        if not raw_file:
            continue
        block_name = _normalize_block_name(str(raw_file))
        if not _BLOCK_PATTERN.match(block_name):
            continue
        acorn_group = str(row["Acorn_grouped"] or "")
        block_counts[block_name][acorn_group] += int(row["count"])

    for block_name in sorted(block_counts, key=_block_index):
        dominant = block_counts[block_name].most_common(1)[0][0]
        if dominant in grouped:
            grouped[dominant].append(block_name)
    return grouped


def select_stratified_blocks(
    dataset_path: Path,
    blocks_per_acorn: int | None = 6,
) -> tuple[list[Path], dict[str, list[str]]]:
    """Select meter block CSVs evenly across ACORN demographic groups, prioritizing ToU households."""
    root = Path(dataset_path)
    halfhourly_blocks = sorted(
        (p for p in root.rglob("block_*.csv") if "halfhourly_dataset" in p.parts),
        key=lambda p: _block_index(p.stem),
    )
    if not halfhourly_blocks:
        raise FileNotFoundError(f"No block_*.csv files found under halfhourly_dataset in {root}")

    households_file = next(root.rglob("informations_households.csv"), None)
    if households_file is None:
        raise FileNotFoundError(f"informations_households.csv not found in {root}")

    acorn_counts: dict[str, Counter[str]] = defaultdict(Counter)
    tou_counts: Counter[str] = Counter()
    with households_file.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            block_name = _normalize_block_name(row.get("file") or "")
            if not block_name:
                continue
            acorn_group = (row.get("Acorn_grouped") or "").strip()
            if acorn_group:
                acorn_counts[block_name][acorn_group] += 1
            if (row.get("stdorToU") or "").strip() == "ToU":
                tou_counts[block_name] += 1

    dominant_group: dict[str, str] = {}
    for block_path in halfhourly_blocks:
        counts = acorn_counts.get(block_path.stem)
        dominant_group[block_path.stem] = counts.most_common(1)[0][0] if counts else "Unknown"

    if blocks_per_acorn is None:
        selected_by_acorn = {
            group: [p.stem for p in halfhourly_blocks if dominant_group[p.stem] == group]
            for group in ACORN_GROUPS
        }
        return halfhourly_blocks, selected_by_acorn

    selected_by_acorn: dict[str, list[str]] = {}
    selected_paths: list[Path] = []
    for group in ACORN_GROUPS:
        candidates = [p for p in halfhourly_blocks if dominant_group[p.stem] == group]
        candidates.sort(key=lambda p: (-tou_counts[p.stem], _block_index(p.stem)))
        picked = candidates[:blocks_per_acorn]
        selected_by_acorn[group] = [p.stem for p in picked]
        selected_paths.extend(picked)

    selected_paths.sort(key=lambda p: _block_index(p.stem))
    return selected_paths, selected_by_acorn


def _clean_and_write_hdfs(
    spark: SparkSession,
    selected_blocks: list[Path],
    households_file: Path,
    weather_file: Path,
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Upload selected raw CSVs to HDFS, apply Phase 2 cleaning rules, and write Snappy Parquet."""
    subprocess.run(
        ["hdfs", "dfs", "-rm", "-r", "-f", "/raw/meters", "/raw/households", "/raw/weather"],
        check=False,
    )
    subprocess.run(
        [
            "hdfs",
            "dfs",
            "-mkdir",
            "-p",
            "/raw/meters",
            "/raw/households",
            "/raw/weather",
            HDFS_CLEANED_DIR,
            HDFS_ANALYTICS_DIR,
        ],
        check=True,
    )
    subprocess.run(["hdfs", "dfs", "-put", "-f", *[str(p) for p in selected_blocks], "/raw/meters/"], check=True)
    subprocess.run(["hdfs", "dfs", "-put", "-f", str(households_file), "/raw/households/"], check=True)
    subprocess.run(["hdfs", "dfs", "-put", "-f", str(weather_file), "/raw/weather/"], check=True)

    # Clean meter readings: normalize nulls, enforce non-negative readings, deduplicate, and IQR-filter
    raw_meters = load_meter_dataframe(spark, f"{HDFS_RAW_PATH}/meters/*.csv").withColumnRenamed(
        "energy(kWh/hh)", "energy_kwh"
    )
    meters_no_null = (
        raw_meters
        .withColumn("LCLid", F.trim(F.col("LCLid")))
        .withColumn("tstp", F.trim(F.col("tstp")).cast("timestamp"))
        .withColumn(
            "energy_kwh",
            F.when(F.trim(F.col("energy_kwh")).isin(MISSING_TOKENS), None)
            .otherwise(F.trim(F.col("energy_kwh")))
            .cast("double"),
        )
        .withColumn("energy_kwh", F.when(F.col("energy_kwh") < 0, None).otherwise(F.col("energy_kwh")))
        .dropDuplicates(["LCLid", "tstp"])
        .dropna(subset=["LCLid", "tstp", "energy_kwh"])
    )
    q1, q3 = meters_no_null.approxQuantile("energy_kwh", [0.25, 0.75], 0.01)
    iqr = q3 - q1
    lower = max(0.0, q1 - 1.5 * iqr)
    upper = q3 + 1.5 * iqr
    meter_clean = meters_no_null.filter((F.col("energy_kwh") >= lower) & (F.col("energy_kwh") <= upper))

    # Clean household metadata: trim strings, map dirty ACORN- tags to Unknown, and deduplicate
    households_clean = load_small_csv(spark, f"{HDFS_RAW_PATH}/households/informations_households.csv")
    for col_name, col_type in households_clean.dtypes:
        if col_type == "string":
            households_clean = households_clean.withColumn(
                col_name,
                F.when(F.trim(F.col(col_name)).isin(MISSING_TOKENS), None).otherwise(F.trim(F.col(col_name))),
            )
    households_clean = (
        households_clean
        .withColumn("Acorn", F.when(F.col("Acorn") == "ACORN-", "Unknown").otherwise(F.col("Acorn")))
        .withColumn("Acorn_grouped", F.when(F.col("Acorn_grouped") == "ACORN-", "Unknown").otherwise(F.col("Acorn_grouped")))
        .dropDuplicates(["LCLid"])
    )
    household_text_cols = [c for c, t in households_clean.dtypes if t == "string"]
    households_clean = households_clean.fillna("Unknown", subset=household_text_cols)

    # Clean hourly weather: cast numeric fields, deduplicate timestamps, and impute medians
    weather_clean = load_small_csv(spark, f"{HDFS_RAW_PATH}/weather/weather_hourly_darksky.csv").select(
        "time", "temperature", "humidity", "windSpeed"
    )
    weather_dtypes = dict(weather_clean.dtypes)
    for num_col in ["temperature", "humidity", "windSpeed"]:
        if weather_dtypes[num_col] == "string":
            weather_clean = weather_clean.withColumn(
                num_col,
                F.when(F.trim(F.col(num_col)).isin(MISSING_TOKENS), None)
                .otherwise(F.trim(F.col(num_col)))
                .cast("double"),
            )
        else:
            weather_clean = weather_clean.withColumn(num_col, F.col(num_col).cast("double"))
        weather_clean = weather_clean.withColumn(
            num_col, F.when(F.isnan(F.col(num_col)), None).otherwise(F.col(num_col))
        )
    if weather_dtypes["time"] == "string":
        weather_clean = weather_clean.withColumn("time", F.trim(F.col("time")).cast("timestamp"))
    else:
        weather_clean = weather_clean.withColumn("time", F.col("time").cast("timestamp"))
    weather_clean = weather_clean.dropna(subset=["time"]).dropDuplicates(["time"])
    weather_medians = {
        c: weather_clean.approxQuantile(c, [0.5], 0.01)[0]
        for c in ["temperature", "humidity", "windSpeed"]
    }
    weather_clean = weather_clean.fillna(weather_medians)

    meter_clean.write.mode("overwrite").option("compression", "snappy").parquet(f"{HDFS_CLEANED_PATH}/meters")
    households_clean.write.mode("overwrite").option("compression", "snappy").parquet(f"{HDFS_CLEANED_PATH}/households")
    weather_clean.write.mode("overwrite").option("compression", "snappy").parquet(f"{HDFS_CLEANED_PATH}/weather")

    return (
        spark.read.parquet(f"{HDFS_CLEANED_PATH}/meters"),
        spark.read.parquet(f"{HDFS_CLEANED_PATH}/households"),
        spark.read.parquet(f"{HDFS_CLEANED_PATH}/weather"),
    )


def prepare_cleaned_hdfs(
    spark: SparkSession,
    blocks_per_acorn: int | None = 6,
    force_rebuild: bool = False,
) -> tuple[DataFrame, DataFrame, DataFrame, dict[str, Any]]:
    """Ensure HDFS /cleaned Parquet tables exist with all 3 ACORN groups and return DataFrames + summary."""
    cleaned_dirs = [
        f"{HDFS_CLEANED_DIR}/meters",
        f"{HDFS_CLEANED_DIR}/households",
        f"{HDFS_CLEANED_DIR}/weather",
    ]
    if not force_rebuild and all(_hdfs_dir_exists(d) for d in cleaned_dirs):
        meters_df = spark.read.parquet(f"{HDFS_CLEANED_PATH}/meters")
        households_df = spark.read.parquet(f"{HDFS_CLEANED_PATH}/households")
        weather_df = spark.read.parquet(f"{HDFS_CLEANED_PATH}/weather")

        active_hh = meters_df.select("LCLid").distinct().join(households_df, on="LCLid", how="inner")
        present_groups = {
            row["Acorn_grouped"]
            for row in active_hh.select("Acorn_grouped").distinct().collect()
        }
        if set(ACORN_GROUPS).issubset(present_groups):
            summary: dict[str, Any] = {
                "reused_hdfs": True,
                "blocks_per_acorn": blocks_per_acorn,
                "selected_blocks_by_acorn": _infer_selected_blocks_by_acorn(active_hh),
                "clean_meter_rows": meters_df.count(),
                "clean_household_rows": households_df.count(),
                "clean_weather_rows": weather_df.count(),
            }
            return meters_df, households_df, weather_df, summary

    import kagglehub

    dataset_path = Path(kagglehub.dataset_download("jeanmidev/smart-meters-in-london"))
    selected_blocks, selected_by_acorn = select_stratified_blocks(
        dataset_path,
        blocks_per_acorn=blocks_per_acorn,
    )
    households_file = next(dataset_path.rglob("informations_households.csv"), None)
    weather_file = next(dataset_path.rglob("weather_hourly_darksky.csv"), None)
    if households_file is None or weather_file is None:
        raise FileNotFoundError(f"Missing households or weather CSV in {dataset_path}")

    meters_df, households_df, weather_df = _clean_and_write_hdfs(
        spark, selected_blocks, households_file, weather_file
    )
    summary = {
        "reused_hdfs": False,
        "blocks_per_acorn": blocks_per_acorn,
        "selected_blocks_by_acorn": selected_by_acorn,
        "clean_meter_rows": meters_df.count(),
        "clean_household_rows": households_df.count(),
        "clean_weather_rows": weather_df.count(),
    }
    return meters_df, households_df, weather_df, summary
