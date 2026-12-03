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
    └── 03_spark_sql_and_eda.ipynb           # Phase 3: Broadcast Joins, Spark SQL & EDA Visualizations
```

## HDFS Storage Layout

Single-node Hadoop HDFS (`hdfs://localhost:9000`, `dfs.replication=1`) separates data into three directories:

- `/raw`: Original CSV files (`halfhourly_dataset` blocks, `informations_households.csv`, `weather_hourly_darksky.csv`). Kept read-only by downstream jobs.
- `/cleaned`: Cleaned Parquet files written during Phase 2 after fixing `"Null"` strings, deduplicating, and removing IQR outliers.
- `/analytics`: Final Spark SQL summary tables and metrics written during Phase 3.

## Running on Google Colab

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
2. **Phase 2 (`notebooks/02_cleaning_and_outliers.ipynb`)**: Loads raw meter logs using `METER_SCHEMA` (without `inferSchema`), cleans missing values and duplicates, filters outliers with `approxQuantile` IQR bounds, and writes Parquet output to `/cleaned`.
3. **Phase 3 (`notebooks/03_spark_sql_and_eda.ipynb`)**: Uses Broadcast Joins across consumption, household tariffs, and weather lookup tables, runs Spark SQL aggregations saved to `/analytics`, and plots summary charts with Matplotlib.
