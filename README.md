# Distributed Smart-Grid Demand & Tariff Analytics

> **4th-Year Big Data Analytics Course Project**  
> **Apache Spark (PySpark) & Hadoop HDFS Pipeline on Google Colab**

---

## 👥 Project Team

- **Ahmed Saad**
- **Mohamed Abu-elhajjaj**
- **Shrief Abdelmoati**
- **Moustafa Mahmoud**
- **Sameh Esam**

---

## 📌 Project Overview

This project implements a scalable, distributed Big Data analytics pipeline using **Apache Spark (PySpark)** and **Hadoop HDFS** on Google Colab to analyze large-scale electricity consumption patterns from the **Smart Meters in London** dataset (~2.5 GB / 30M+ rows).

The primary objective is to evaluate the impact of **Dynamic Time-of-Use (ToU)** tariffs versus **Standard (Std)** flat-rate tariffs on household peak load shifting, correlate demand with London meteorological observations, and demonstrate distributed data engineering best practices across storage, cleaning, and SQL analytics.

---

## 📂 Repository Structure

```text
spark-smart-grid-analytics/
├── README.md
├── requirements.txt                         # Colab dependencies (pyspark, kagglehub, matplotlib)
├── src/
│   ├── __init__.py
│   ├── spark_config.py                      # HDFS paths, explicit METER_SCHEMA with tstp, load_small_csv, and Colab get_spark_session
│   └── rdd_ops.py                           # 7 core RDD operations for Phase 1
└── notebooks/
    ├── 01_hdfs_and_rdd_ops.ipynb            # Phase 1: HDFS + RDDs
    ├── 02_cleaning_and_outliers.ipynb       # Phase 2: DataFrames Cleaning, Duplicates, Missing Values, IQR Outliers & Parquet
    └── 03_spark_sql_and_eda.ipynb           # Phase 3: Broadcast Joins, Spark SQL & EDA Visualizations
```

---

## 🏛️ System Architecture: Three-Layer HDFS Storage

All distributed data on single-node pseudo-distributed Hadoop HDFS (`hdfs://localhost:9000`, `dfs.replication=1`) is separated into three isolated layers:

```text
hdfs://localhost:9000/
├── /raw/                    # Tier 1: Immutable Ingested CSV Files
│   ├── halfhourly_dataset/          # London smart meter half-hourly logs (block_0.csv ... block_N.csv)
│   ├── informations_households.csv  # Household metadata, tariff designations (Std vs. ToU), Acorn groups
│   └── weather_hourly_darksky.csv   # Hourly temperature, humidity, wind speed, summary
│
├── /cleaned/                # Tier 2: Validated Parquet Datasets (Phase 2)
│   └── (Snappy-compressed Parquet; duplicates, "Null" strings, and IQR outliers removed)
│
└── /analytics/              # Tier 3: Spark SQL Aggregated Analytical Marts (Phase 3)
    └── (KPI tables, hourly load curves, weather correlation summaries, ToU shift metrics)
```

> [!IMPORTANT]
> **Immutability of `/raw`**: Raw source CSV files in `/raw` are never overwritten or mutated in place; downstream Spark jobs read from `/raw` or `/cleaned` and write new outputs to the next tier.

---

## 📊 Dataset Overview

1. **`halfhourly_logs`** (`halfhourly_dataset/*.csv`):
   - Loaded with explicit `METER_SCHEMA` (`LCLid`, `tstp`, `energy(kWh/hh)` as `StringType`) via `load_meter_dataframe` to avoid double-scanning ~2.5 GB of CSV data with `inferSchema`.
2. **`informations_households`** (`informations_households.csv`):
   - Small household lookup table (`LCLid`, `stdorToU`, `Acorn`, `Acorn_grouped`, `file`) loaded via `load_small_csv`.
3. **`weather_hourly`** (`weather_hourly_darksky.csv`):
   - Small hourly weather lookup table (`temperature`, `humidity`, `windSpeed`, `time`, `summary`) loaded via `load_small_csv`.

---

## ☁️ Cloud Dataset Access (Google Colab)

No multi-gigabyte CSV files are stored in this repository or downloaded locally. Inside Google Colab, the full Smart Meters in London archive is pulled directly from Kaggle via `kagglehub` before ingesting into HDFS `/raw`:

```python
import kagglehub

# Download directly inside the Google Colab runtime (no local downloads)
dataset_path = kagglehub.dataset_download("jeanmidev/smart-meters-in-london")
print("Dataset downloaded to:", dataset_path)
```

Install Colab dependencies from `requirements.txt` when starting a runtime:

```bash
pip install -r requirements.txt
```

---

## 🛡️ Engineering Guardrails

- **Explicit Meter Schema**: `load_meter_dataframe` enforces `METER_SCHEMA` (`LCLid`, `tstp`, `energy(kWh/hh)`) without `inferSchema` on the ~30M+ row consumption logs; `load_small_csv` is reserved exclusively for small lookup CSVs.
- **Colab Spark Configuration**: `get_spark_session` configures `local[*]`, `4g` driver memory, `8` shuffle partitions, and `spark.sql.ansi.enabled=false`.
- **Driver Memory Protection**: Unaggregated `.collect()` or `.toPandas()` calls are prohibited; distributed transformations execute inside Spark workers and only compact aggregated summaries ($\le$ 100 rows) are collected for Matplotlib plotting.

---

## 🚀 Pipeline Phases

1. **Phase 1 — HDFS Setup & Core RDD Operations (`notebooks/01_hdfs_and_rdd_ops.ipynb`)**:
   - Pseudo-distributed Hadoop HDFS setup (`hdfs://localhost:9000`, `dfs.replication=1`) and raw CSV block ingestion into `/raw`.
   - Modular pure functions in `src/rdd_ops.py` covering all 7 core RDD operations (`filter`, `map`, `flatMap`, `reduce`, `groupByKey`, `reduceByKey`, `join`).
2. **Phase 2 — Cleaning, Outliers & Parquet (`notebooks/02_cleaning_and_outliers.ipynb`)**:
   - DataFrame string cleansing (`"Null"` literals, `Acorn` parsing), deduplication, missing-value handling, distributed `approxQuantile` IQR outlier filtering, and CSV-to-Parquet compression into `/cleaned`.
3. **Phase 3 — Spark SQL, Broadcast Joins & EDA (`notebooks/03_spark_sql_and_eda.ipynb`)**:
   - Broadcast Joins across consumption, tariff (`stdorToU`), and weather tables, Spark SQL queries written to `/analytics`, and Matplotlib EDA visualizations evaluating Dynamic Time-of-Use peak load shifting.
