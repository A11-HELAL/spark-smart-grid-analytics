"""Core PySpark RDD transformations for Phase 1 smart meter analysis."""

from typing import Dict, List, Tuple
from pyspark import RDD


def filter_valid_meter_rows(raw_rdd: RDD) -> RDD:
    """Filter out CSV headers, malformed lines, 'Null' strings, and negative kWh."""
    def _is_valid(line: str) -> bool:
        if not line or "LCLid" in line:
            return False
        parts = line.split(",")
        if len(parts) != 3:
            return False
        raw_val = parts[2].strip()
        if raw_val in ("Null", "NULL", "null", ""):
            return False
        try:
            val = float(raw_val)
            return val >= 0.0
        except ValueError:
            return False

    def _parse(line: str) -> Tuple[str, str, float]:
        parts = line.split(",")
        return parts[0].strip(), parts[1].strip(), float(parts[2].strip())

    return raw_rdd.filter(_is_valid).map(_parse)


def map_to_household_kwh_pairs(valid_rdd: RDD) -> RDD:
    """Map validated meter records into (LCLid, kWh) key-value pairs."""
    return valid_rdd.map(lambda record: (record[0], float(record[2])))


def extract_tariff_acorn_tokens(household_raw_rdd: RDD) -> RDD:
    """Split household CSV lines into flat tariff and Acorn metadata tokens."""
    def _tokenize(line: str) -> List[str]:
        if not line or "LCLid" in line:
            return []
        parts = [p.strip() for p in line.split(",") if p.strip()]
        # Skip LCLid (index 0) and keep tariff and demographic tags
        return parts[1:] if len(parts) > 1 else []

    return household_raw_rdd.flatMap(_tokenize)


def find_peak_reading(pair_rdd: RDD) -> Tuple[str, float]:
    """Find the single (LCLid, kWh) record with the highest reading."""
    return pair_rdd.reduce(lambda a, b: a if a[1] >= b[1] else b)


def group_readings_by_household(pair_rdd: RDD) -> RDD:
    """Group all kWh readings per household ID into a list."""
    return pair_rdd.groupByKey().mapValues(list)


def sum_kwh_by_household(pair_rdd: RDD) -> RDD:
    """Sum total kWh consumption for each household using reduceByKey."""
    return pair_rdd.reduceByKey(lambda a, b: a + b)


def join_and_aggregate_by_tariff(
    meter_totals_rdd: RDD,
    household_tariff_rdd: RDD,
) -> Dict[str, Dict[str, float]]:
    """Join household totals with tariffs and compute Std vs. ToU averages."""
    # Join on LCLid -> (LCLid, (total_kwh, tariff))
    joined_rdd = meter_totals_rdd.join(household_tariff_rdd)

    # Map to (tariff, (total_kwh, 1)) and sum totals + household counts
    tariff_pairs = joined_rdd.map(lambda item: (item[1][1], (item[1][0], 1)))
    tariff_aggregated = tariff_pairs.reduceByKey(
        lambda a, b: (a[0] + b[0], a[1] + b[1])
    )

    # Collect only the 2 summary rows (Std and ToU) back to the driver
    collected = tariff_aggregated.collect()

    summary: Dict[str, Dict[str, float]] = {}
    for tariff, (total_kwh, count) in collected:
        avg_kwh = (total_kwh / count) if count > 0 else 0.0
        summary[tariff] = {
            "total_kwh": round(total_kwh, 4),
            "count": count,
            "avg_kwh": round(avg_kwh, 4),
        }

    return summary
