# Distributed Smart-Grid Demand & Tariff Analytics

4th-Year Big Data Analytics Course Project analyzing the Smart Meters in London dataset (~2.5 GB / 30M+ rows) with PySpark and Hadoop HDFS on Google Colab.

## Team Members

- Ahmed Saad
- Mohamed Abu-elhajjaj
- Shrief Abdelmoati
- Hassan Abdmaged
- Sameh Esam
- Mostafa Mahmoud

## Project Overview

We compare household electricity demand under Dynamic Time-of-Use (`ToU`) tariffs versus Standard (`Std`) flat-rate tariffs, examine peak load shifting, and correlate consumption with London hourly weather observations.

## Repository Structure

```text
spark-smart-grid-analytics/
├── README.md
├── requirements.txt                         # Colab dependencies (pyspark, kagglehub, matplotlib)
├── src/
│   ├── __init__.py
│   ├── spark_config.py                      # HDFS paths, explicit METER_SCHEMA, load_small_csv, and Colab get_spark_session
│   └── rdd_ops.py                           # 7 core RDD operations for Phase 1
└── notebooks/
    ├── 01_hdfs_and_rdd_ops.ipynb            # Phase 1: HDFS + RDDs
    ├── 02_cleaning_and_outliers.ipynb       # Phase 2: DataFrames Cleaning, Duplicates, Missing Values, IQR Outliers & Parquet
    └── 03_spark_sql_and_eda.ipynb           # Phase 3: Spark SQL, Window Functions, 3-Table Joins & EDA
```

## HDFS Storage Layout

Single-node Hadoop HDFS (`hdfs://localhost:9000`, `dfs.replication=1`) separates data into three directories:

- `/raw`: Original CSV files (`halfhourly_dataset` blocks, `informations_households.csv`, `weather_hourly_darksky.csv`). Kept read-only by downstream jobs.
- `/cleaned`: Cleaned Parquet files written during Phase 2 after fixing `"Null"` strings, deduplicating, and removing IQR outliers.
- `/analytics`: Final Spark SQL summary tables written during Phase 3 (`hourly_tariff_profile`, `weather_demand_summary`, `top_households`).

## Run Notebooks in Google Colab

Open any phase directly in Google Colab:

- [Phase 1 — HDFS & Core RDD Operations](https://colab.research.google.com/github/A11-HELAL/spark-smart-grid-analytics/blob/main/notebooks/01_hdfs_and_rdd_ops.ipynb)
- [Phase 2 — Cleaning, Missing Values & IQR Outliers](https://colab.research.google.com/github/A11-HELAL/spark-smart-grid-analytics/blob/main/notebooks/02_cleaning_and_outliers.ipynb)
- [Phase 3 — Spark SQL, Window Functions & EDA](https://colab.research.google.com/github/A11-HELAL/spark-smart-grid-analytics/blob/main/notebooks/03_spark_sql_and_eda.ipynb)

No large CSV files are stored in Git or downloaded locally. Each notebook runs inside Google Colab, installs `requirements.txt`, and pulls the dataset straight from Kaggle using `kagglehub`:

```python
import kagglehub

dataset_path = kagglehub.dataset_download("jeanmidev/smart-meters-in-london")
print("Dataset downloaded to:", dataset_path)
```

Install dependencies inside a Colab runtime with:

```bash
pip install -r requirements.txt
```

## Pipeline Phases

1. **Phase 1 (`notebooks/01_hdfs_and_rdd_ops.ipynb`)**: Starts single-node Hadoop HDFS, ingests raw CSV files into `/raw`, and executes the 7 core RDD operations from `src/rdd_ops.py` (`filter`, `map`, `flatMap`, `reduce`, `groupByKey`, `reduceByKey`, `join`).
2. **Phase 2 (`notebooks/02_cleaning_and_outliers.ipynb`)**: Loads raw meter logs using `METER_SCHEMA` (without `inferSchema`), cleans missing values and duplicates, removes outliers with `approxQuantile` IQR bounds, writes Snappy Parquet output to `/cleaned`, and benchmarks CSV vs. Parquet.
3. **Phase 3 (`notebooks/03_spark_sql_and_eda.ipynb`)**: Registers `/cleaned` Parquet tables as Spark SQL views (`createOrReplaceTempView`) and runs pure Spark SQL via `q()`/`qp()` helpers — filtering (`WHERE`, `DISTINCT`, `IN`, `LIKE`, `BETWEEN`), `GROUP BY`/`HAVING`, 3-table weather join, `LEFT JOIN`/`LEFT ANTI`/`LEFT SEMI`, window functions (`ROW_NUMBER`, `RANK`, `WITH` CTE), 24-hour Peak vs. Off-Peak load profiles, and saves final Snappy Parquet summary tables to HDFS `/analytics`.

## Key Verified Results (Google Colab)

| Phase | Dataset Scope | Key Verified Findings |
|---|---|---|
| **Phase 1** | `block_0` (1.22M rows) | Peak single reading `MAC004179 -> 8.1710 kWh`; revealed dirty `'ACORN-'` metadata tag; computed RDD `join` tariff summary (`Std` vs. `ToU`). |
| **Phase 2** | `block_0` (1.22M rows) | Dropped 50 null meter rows; imputed weather medians (`9.83 C`, `0.81`, `3.66`); removed 113,513 IQR outliers (`[0.0000, 1.1395]`); Snappy Parquet storage shrank `54.81 MB -> 3.86 MB` (**93.0% smaller**) and query latency dropped `2.45s -> 1.07s` (**2.29x faster**). |
| **Phase 3** | `block_0`–`block_2` (3,840,184 clean rows; 150 active households: 118 `Std`, 32 `ToU`) | `ToU` averaged 8.8%–13.2% lower consumption across all temperature bands (`Cold < 5 C`: `0.2679` vs `0.2973 kWh`; `Mild`: `0.2607` vs `0.2860 kWh`; `Warm`: `0.2318` vs `0.2672 kWh`), and 6.5% lower during Peak hours (`17:00-20:00`: `0.3538` vs `0.3785 kWh`); saved 3 summary Parquet tables to HDFS `/analytics`. |
