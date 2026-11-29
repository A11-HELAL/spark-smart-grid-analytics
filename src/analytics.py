"""Phase 3: Spark SQL analytics (tariff peak shifting + temperature impact).

Registered views expected by the queries:
    meter_hourly(LCLid, hour, kwh_hour)   -> see hourly_household_load()
    households(LCLid, tariff, acorn, acorn_group)
    weather(hour, temperature, humidity, windSpeed)
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Assumption (documented in the notebook): evening peak window, hour-of-day inclusive.
PEAK_START_HOUR = 17
PEAK_END_HOUR = 20


def hourly_household_load(clean_meter: DataFrame) -> DataFrame:
    """Half-hourly -> hourly kWh per household (aligns with hourly weather)."""
    return clean_meter.groupBy("LCLid", F.date_trunc("hour", "ts").alias("hour")).agg(
        F.sum("energy_kwh").alias("kwh_hour")
    )


# Q1: average hourly load curve per tariff (Std vs ToU) -> the 24h demand shape.
Q_LOAD_CURVE = """
SELECT /*+ BROADCAST(h) */
       h.tariff,
       hour(m.hour)               AS hour_of_day,
       ROUND(AVG(m.kwh_hour), 4)  AS avg_kwh
FROM meter_hourly m
JOIN households h ON m.LCLid = h.LCLid
GROUP BY h.tariff, hour(m.hour)
ORDER BY h.tariff, hour_of_day
"""

# Q2: share of each household's daily demand that falls in the peak window,
# averaged per tariff. Lower for ToU => dynamic pricing shifts demand away from peak.
Q_PEAK_SHARE = f"""
WITH per_household AS (
  SELECT /*+ BROADCAST(h) */ m.LCLid, h.tariff,
         SUM(CASE WHEN hour(m.hour) BETWEEN {PEAK_START_HOUR} AND {PEAK_END_HOUR} THEN m.kwh_hour ELSE 0 END) AS peak_kwh,
         SUM(m.kwh_hour) AS total_kwh
  FROM meter_hourly m
  JOIN households h ON m.LCLid = h.LCLid
  GROUP BY m.LCLid, h.tariff
)
SELECT tariff,
       COUNT(*)                                          AS households,
       ROUND(AVG(peak_kwh / NULLIF(total_kwh, 0)), 4)    AS avg_peak_share,
       ROUND(AVG(total_kwh), 2)                          AS avg_total_kwh
FROM per_household
GROUP BY tariff
ORDER BY tariff
"""

# Q3: temperature impact: average / peak hourly demand per household by 5C bucket.
Q_TEMPERATURE = """
WITH grid_hourly AS (
  SELECT hour, AVG(kwh_hour) AS avg_kwh_per_household
  FROM meter_hourly
  GROUP BY hour
)
SELECT /*+ BROADCAST(w) */
       CAST(FLOOR(w.temperature / 5) * 5 AS INT)  AS temp_bucket_c,
       COUNT(*)                                    AS hours,
       ROUND(AVG(g.avg_kwh_per_household), 4)      AS avg_kwh_per_household,
       ROUND(MAX(g.avg_kwh_per_household), 4)      AS peak_kwh_per_household
FROM grid_hourly g
JOIN weather w ON g.hour = w.hour
GROUP BY CAST(FLOOR(w.temperature / 5) * 5 AS INT)
ORDER BY temp_bucket_c
"""

# Q4: demographic cut: average hourly kWh by Acorn group and tariff.
Q_ACORN_TARIFF = """
SELECT /*+ BROADCAST(h) */
       h.acorn_group, h.tariff,
       COUNT(DISTINCT m.LCLid)     AS households,
       ROUND(AVG(m.kwh_hour), 4)   AS avg_kwh_hour
FROM meter_hourly m
JOIN households h ON m.LCLid = h.LCLid
GROUP BY h.acorn_group, h.tariff
ORDER BY h.acorn_group, h.tariff
"""


def temperature_correlation(spark) -> float:
    """Pearson correlation between hourly temperature and avg demand per household."""
    row = spark.sql(
        """
        SELECT /*+ BROADCAST(w) */ corr(w.temperature, g.avg_kwh) AS r
        FROM (SELECT hour, AVG(kwh_hour) AS avg_kwh FROM meter_hourly GROUP BY hour) g
        JOIN weather w ON g.hour = w.hour
        """
    ).first()
    return float(row["r"]) if row["r"] is not None else float("nan")
