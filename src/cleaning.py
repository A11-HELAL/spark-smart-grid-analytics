"""Phase 2: distributed cleaning, missing-value handling and IQR outlier filtering.

All functions take and return Spark DataFrames (nothing is collected to the Driver
except tiny aggregates: quantiles, one-row reports).

Contract notes
--------------
* No inferSchema: CSVs are read as strings and cast explicitly with try_cast, so the
  literal "Null" strings in the energy column never crash the parser.
* Columns are located BY NAME (case/space-insensitive) because the real Kaggle files
  have more columns / a different order than the 3-column schema used in Phase 1.
"""

from typing import Dict, List, Sequence, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Accepted header names (lower-case, stripped) -> the first match wins.
METER_TS_CANDIDATES = ("tstp", "datetime", "day")
METER_ENERGY_CANDIDATES = ("energy(kwh/hh)", "kwh/hh (per half hour)", "kwh/hh")
NULL_TOKENS = ("null", "nan", "none", "")

VALID_TARIFFS = {"std": "Std", "tou": "ToU"}
VALID_ACORN_GROUPS = ("Affluent", "Comfortable", "Adversity")


def _find_col(df: DataFrame, candidates: Sequence[str]) -> str:
    lookup = {c.strip().lower(): c for c in df.columns}
    for cand in candidates:
        if cand in lookup:
            return lookup[cand]
    raise ValueError(f"None of {list(candidates)} found in columns {df.columns}")


def _quote(col_name: str) -> str:
    return "`" + col_name.replace("`", "``") + "`"


# ----------------------------------------------------------------------------
# Smart-meter logs
# ----------------------------------------------------------------------------
def clean_meter_logs(raw_df: DataFrame) -> DataFrame:
    """Return (LCLid, ts, energy_kwh): typed, "Null" -> NULL, negatives -> NULL."""
    ts_col = _find_col(raw_df, METER_TS_CANDIDATES)
    energy_col = _find_col(raw_df, METER_ENERGY_CANDIDATES)

    energy_txt = F.trim(F.col(_quote(energy_col)))
    energy = F.when(F.lower(energy_txt).isin(*NULL_TOKENS), F.lit(None)).otherwise(
        F.expr(f"try_cast(trim({_quote(energy_col)}) as double)")
    )
    # keep only 'yyyy-MM-dd HH:mm:ss' (the raw value has 7 fractional digits)
    ts = F.expr(f"try_to_timestamp(substring(trim({_quote(ts_col)}), 1, 19), 'yyyy-MM-dd HH:mm:ss')")

    out = (
        raw_df.select(
            F.trim(F.col("LCLid")).alias("LCLid"),
            ts.alias("ts"),
            energy.alias("energy_kwh"),
        )
        .filter(F.col("LCLid").isNotNull() & F.col("ts").isNotNull())
    )
    # a negative half-hourly consumption is physically invalid -> treat as missing
    return out.withColumn(
        "energy_kwh", F.when(F.col("energy_kwh") < 0, F.lit(None)).otherwise(F.col("energy_kwh"))
    )


def drop_missing_energy(df: DataFrame) -> DataFrame:
    """Missing share is tiny in time-series meter logs -> drop rows (imputing would invent usage)."""
    return df.filter(F.col("energy_kwh").isNotNull())


# ----------------------------------------------------------------------------
# Households (Acorn / tariff label standardisation with regex)
# ----------------------------------------------------------------------------
def clean_households(raw_df: DataFrame) -> DataFrame:
    """Standardise tariff + Acorn labels. 'ACORN-A' -> 'A', 'ACORN-U'/'ACORN-' -> 'Unknown'."""
    tariff_key = F.lower(F.trim(F.col("stdorToU")))
    tariff = F.when(tariff_key == "std", F.lit("Std")).when(tariff_key == "tou", F.lit("ToU"))

    acorn_code = F.upper(F.trim(F.regexp_replace(F.col("Acorn"), r"(?i)^\s*acorn[-_ ]*", "")))
    acorn_code = F.when(acorn_code.isNull() | acorn_code.isin("", "U", "QQQQ"), F.lit("Unknown")).otherwise(acorn_code)

    group = F.initcap(F.trim(F.col("Acorn_grouped")))
    group = F.when(group.isin(*VALID_ACORN_GROUPS), group).otherwise(F.lit("Unknown"))

    return (
        raw_df.select(
            F.trim(F.col("LCLid")).alias("LCLid"),
            tariff.alias("tariff"),
            acorn_code.alias("acorn"),
            group.alias("acorn_group"),
        )
        .filter(F.col("LCLid").isNotNull() & F.col("tariff").isNotNull())
        .dropDuplicates(["LCLid"])
    )


# ----------------------------------------------------------------------------
# Weather
# ----------------------------------------------------------------------------
WEATHER_NUMERIC = ("temperature", "humidity", "windSpeed")


def clean_weather(raw_df: DataFrame, impute: bool = True) -> DataFrame:
    """Return (hour, temperature, humidity, windSpeed): typed, hourly-unique, median-imputed."""
    lookup = {c.strip().lower(): c for c in raw_df.columns}
    missing = [c for c in ("time", *WEATHER_NUMERIC) if c.lower() not in lookup]
    if missing:
        raise ValueError(f"Weather file is missing columns: {missing}")

    cols = [
        F.expr(
            f"date_trunc('hour', try_to_timestamp(substring(trim({_quote(lookup['time'])}), 1, 19), 'yyyy-MM-dd HH:mm:ss'))"
        ).alias("hour")
    ]
    for name in WEATHER_NUMERIC:
        cols.append(F.expr(f"try_cast(trim({_quote(lookup[name.lower()])}) as double)").alias(name))

    df = raw_df.select(*cols).filter(F.col("hour").isNotNull()).dropDuplicates(["hour"])
    return impute_with_median(df, WEATHER_NUMERIC) if impute else df


def impute_with_median(df: DataFrame, columns: Sequence[str], rel_error: float = 0.01) -> DataFrame:
    """Fill NULLs with each column's approximate median (distributed approxQuantile)."""
    fills: Dict[str, float] = {}
    for c in columns:
        q = df.approxQuantile(c, [0.5], rel_error)
        if q:
            fills[c] = q[0]
    return df.fillna(fills)


# ----------------------------------------------------------------------------
# Reports + distributed IQR
# ----------------------------------------------------------------------------
def missing_report(df: DataFrame, columns: Sequence[str]) -> DataFrame:
    """One-row DataFrame: total rows + null count per column."""
    aggs = [F.count(F.lit(1)).alias("rows")] + [
        F.sum(F.col(c).isNull().cast("int")).alias(f"{c}_nulls") for c in columns
    ]
    return df.agg(*aggs)


def iqr_bounds(df: DataFrame, column: str, k: float = 1.5, rel_error: float = 0.01) -> Dict[str, float]:
    """Distributed IQR fences using approxQuantile (no full sort, no collect of data)."""
    q1, q3 = df.approxQuantile(column, [0.25, 0.75], rel_error)
    iqr = q3 - q1
    return {
        "q1": q1,
        "q3": q3,
        "iqr": iqr,
        "lower": max(0.0, q1 - k * iqr),  # consumption can't be negative
        "upper": q3 + k * iqr,
    }


def filter_iqr_outliers(df: DataFrame, column: str, lower: float, upper: float) -> DataFrame:
    return df.filter((F.col(column) >= lower) & (F.col(column) <= upper))
