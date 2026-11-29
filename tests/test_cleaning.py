"""Mock-data tests (<= 100 rows) for Phase 2 cleaning. Run: pytest tests/ -v"""

from src.cleaning import (
    clean_households,
    clean_meter_logs,
    clean_weather,
    drop_missing_energy,
    filter_iqr_outliers,
    iqr_bounds,
)


def _rows(df):
    return [r.asDict() for r in df.collect()]


def test_meter_three_column_format_handles_null_negative_and_bad_lines(spark):
    df = spark.createDataFrame(
        [
            ("MAC1", "2013-01-01 00:30:00.0000000", "0.250"),
            ("MAC1", "2013-01-01 01:00:00.0000000", "Null"),
            ("MAC1", "2013-01-01 01:30:00.0000000", "-0.150"),
            ("MAC1", "not-a-date", "0.1"),
        ],
        ["LCLid", "day", "energy(kWh/hh)"],
    )
    cleaned = clean_meter_logs(df)
    assert cleaned.count() == 3  # bad timestamp row removed
    kept = drop_missing_energy(cleaned)
    assert [r["energy_kwh"] for r in _rows(kept)] == [0.25]


def test_meter_kaggle_seven_column_format_is_resolved_by_name(spark):
    df = spark.createDataFrame(
        [("MAC1", "2013-01-01 00:30:00.0000000", "Std", "2013-01-01 00:30:00.0000000", " 0.5 ", "ACORN-A", "Affluent")],
        ["LCLid", "tstp", "stdorToU", "DateTime", "KWH/hh (per half hour) ", "Acorn", "Acorn_grouped"],
    )
    row = clean_meter_logs(df).first()
    assert row["LCLid"] == "MAC1" and row["energy_kwh"] == 0.5


def test_household_label_standardisation(spark):
    df = spark.createDataFrame(
        [
            ("MAC1", "Std", "ACORN-A", "Affluent"),
            ("MAC2", " tou ", " acorn-b ", "comfortable"),
            ("MAC3", "ToU", "ACORN-U", "ACORN-U"),
            ("MAC4", "ToU", "ACORN-", None),
            ("MAC1", "Std", "ACORN-A", "Affluent"),  # duplicate
            ("MAC5", "weird", "ACORN-C", "Affluent"),  # invalid tariff dropped
        ],
        ["LCLid", "stdorToU", "Acorn", "Acorn_grouped"],
    )
    out = {r["LCLid"]: r for r in _rows(clean_households(df))}
    assert set(out) == {"MAC1", "MAC2", "MAC3", "MAC4"}
    assert out["MAC2"]["tariff"] == "ToU" and out["MAC2"]["acorn"] == "B" and out["MAC2"]["acorn_group"] == "Comfortable"
    assert out["MAC3"]["acorn"] == "Unknown" and out["MAC3"]["acorn_group"] == "Unknown"
    assert out["MAC4"]["acorn"] == "Unknown"


def test_weather_by_header_and_median_imputation(spark):
    df = spark.createDataFrame(
        [
            ("10", "2013-01-01 00:00:00", "4.0", "0.5", "2.0"),
            ("10", "2013-01-01 01:00:00", "6.0", "0.6", "3.0"),
            ("10", "2013-01-01 02:00:00", "", "0.7", "4.0"),
            ("10", "2013-01-01 02:00:00", "", "0.7", "4.0"),  # duplicate hour
        ],
        ["visibility", "time", "temperature", "humidity", "windSpeed"],
    )
    out = clean_weather(df)
    assert out.count() == 3
    assert out.filter("temperature IS NULL").count() == 0


def test_iqr_filter_removes_spike(spark):
    values = [(float(v),) for v in [1, 2, 2, 3, 3, 3, 4, 4, 5, 100]]
    df = spark.createDataFrame(values, ["energy_kwh"])
    b = iqr_bounds(df, "energy_kwh", rel_error=0.0)
    kept = filter_iqr_outliers(df, "energy_kwh", b["lower"], b["upper"])
    assert kept.count() == 9 and kept.agg({"energy_kwh": "max"}).first()[0] == 5.0
