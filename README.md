# GridPulse London — Distributed Smart-Grid Demand & Tariff Analytics

End-to-end distributed energy analytics pipeline processing 24.65M+ London smart-meter readings across Hadoop 3.4.x HDFS and PySpark 4.x, from raw RDD ingestion and SQL cohort profiling to distributed XGBoost short-term load forecasting. A decoupled, zero-Java JSON scoring engine serves counterfactual Dynamic Time-of-Use (`ToU`) tariff simulations in production with exact numeric parity (`max_abs_diff = 0.000000`).

**Live Demo:** [https://spark-smart-grid-analytics.streamlit.app/](https://spark-smart-grid-analytics.streamlit.app/)

## Repository Structure

```text
spark-smart-grid-analytics/
├── README.md
├── requirements.txt                         # PySpark / Colab pipeline dependencies
├── .streamlit/
│   └── config.toml                          # Streamlit dark theme & server settings
├── src/
│   ├── __init__.py
│   ├── spark_config.py                      # HDFS paths, METER_SCHEMA, CSV loaders, and SparkSession factory
│   ├── rdd_ops.py                           # Phase 1 PySpark RDD transformations
│   ├── data_pipeline.py                     # Stratified ACORN block selection & HDFS /cleaned pipeline
│   └── model_scorer.py                      # Spark-to-JSON exporter & zero-Java inference engine
├── notebooks/
│   ├── 01_hdfs_and_rdd_ops.ipynb            # Phase 1: HDFS + RDDs
│   ├── 02_cleaning_and_outliers.ipynb       # Phase 2: Cleaning, Missing Values, IQR Outliers & Parquet
│   ├── 03_spark_sql_and_eda.ipynb           # Phase 3: Spark SQL, Window Functions & EDA
│   └── 04_ml_demand_forecasting.ipynb       # Phase 4: Distributed MLlib / Spark XGBoost Forecasting
├── models/
│   ├── model_bundle.json                    # Exported StringIndexer + OHE + XGBoost 3.4.1 bundle (823.5 KB)
│   └── model_metrics.json                   # Chronological holdout metrics, feature gains & load profile
└── streamlit_app/
    ├── app.py                               # GridPulse London interactive forecasting dashboard
    └── requirements.txt                     # Cloud runtime dependencies (zero PySpark / Java)
```

## HDFS Storage Layout

Single-node Hadoop HDFS (`hdfs://localhost:9000`, `dfs.replication=1`) isolates raw ingestion, cleaned Parquet storage, SQL outputs, ML features, and serialized models:

- `/raw`: Original CSV inputs (`halfhourly_dataset` meter blocks, `informations_households.csv`, `weather_hourly_darksky.csv`), preserved read-only.
- `/cleaned`: Deduplicated, IQR-filtered Snappy Parquet tables (`meters`, `households`, `weather`) produced in Phase 2 and reused downstream via `prepare_cleaned_hdfs`.
- `/analytics`: Phase 3 Spark SQL summary Parquet tables (`hourly_tariff_profile`, `weather_demand_summary`, `top_households`).
- `/ml_features`: Phase 4 hourly cohort feature matrix (`hour_ts`, tariff, ACORN tier, calendar indicators, temperature, humidity, wind speed, heating degree days).
- `/models/best_load_forecaster`: Fitted PySpark `PipelineModel` saved natively to HDFS before JSON bundle extraction.

## Run Notebooks in Google Colab

Launch any pipeline stage directly in Google Colab:

- [Phase 1 — HDFS & Core RDD Operations](https://colab.research.google.com/github/A11-HELAL/spark-smart-grid-analytics/blob/main/notebooks/01_hdfs_and_rdd_ops.ipynb)
- [Phase 2 — Cleaning, Missing Values & IQR Outliers](https://colab.research.google.com/github/A11-HELAL/spark-smart-grid-analytics/blob/main/notebooks/02_cleaning_and_outliers.ipynb)
- [Phase 3 — Spark SQL, Window Functions & EDA](https://colab.research.google.com/github/A11-HELAL/spark-smart-grid-analytics/blob/main/notebooks/03_spark_sql_and_eda.ipynb)
- [Phase 4 — Distributed ML Demand Forecasting & Model Export](https://colab.research.google.com/github/A11-HELAL/spark-smart-grid-analytics/blob/main/notebooks/04_ml_demand_forecasting.ipynb)

No raw CSV or Parquet files are stored in Git. Each Colab notebook installs `requirements.txt` and downloads the Smart Meters in London dataset directly from Kaggle via `kagglehub`:

```python
import kagglehub

dataset_path = kagglehub.dataset_download("jeanmidev/smart-meters-in-london")
```

```bash
pip install -r requirements.txt
```

## Pipeline Architecture (Phases 1–4)

1. **Phase 1 (`notebooks/01_hdfs_and_rdd_ops.ipynb`)**: Bootstraps single-node Hadoop HDFS, loads raw meter logs to `/raw`, and runs seven low-level RDD operations via `src/rdd_ops.py` (`filter`, `map`, `flatMap`, `reduce`, `groupByKey`, `reduceByKey`, `join`).
2. **Phase 2 (`notebooks/02_cleaning_and_outliers.ipynb`)**: Enforces `METER_SCHEMA` without schema inference, standardizes `"Null"` strings, drops duplicate `(LCLid, tstp)` keys, applies distributed `approxQuantile` IQR outlier bounds, writes Snappy Parquet to `/cleaned`, and benchmarks CSV vs. Parquet I/O.
3. **Phase 3 (`notebooks/03_spark_sql_and_eda.ipynb`)**: Registers `/cleaned` Parquet tables as Spark SQL temp views and executes `WHERE`/`IN`/`LIKE`/`BETWEEN` queries, 3-table weather joins, `LEFT ANTI`/`LEFT SEMI` joins, CTEs, and `ROW_NUMBER`/`RANK` window functions before persisting `/analytics` summaries.
4. **Phase 4 (`notebooks/04_ml_demand_forecasting.ipynb`)**: Builds a stratified 18-block dataset (`src/data_pipeline.py`), aggregates hourly tariff × ACORN × weather cohorts into `/ml_features`, splits chronologically (80/20 temporal cutoff), benchmarks four Spark MLlib / XGBoost regressors with a 3-fold `CrossValidator` overfit guard, saves the fitted pipeline to `/models/best_load_forecaster`, and exports `models/model_bundle.json` and `models/model_metrics.json` via `src/model_scorer.py`.

## Verified Results

| Phase | Dataset Scope | Key Verified Findings |
|---|---|---|
| **Phase 1** | `block_0` (1.22M rows) | Peak single reading `MAC004179 -> 8.1710 kWh`; uncovered `'ACORN-'` metadata anomalies; computed RDD `join` tariff summary (`Std` vs. `ToU`). |
| **Phase 2** | `block_0` (1.22M rows) | Dropped 50 null meter rows; imputed weather medians (`9.83 C`, `0.81`, `3.66`); removed 113,513 IQR outliers (`[0.0000, 1.1395]`); Snappy Parquet shrank `54.81 MB -> 3.86 MB` (**93.0% smaller**) and read latency dropped `2.45s -> 1.07s` (**2.29x faster**). |
| **Phase 3** | `block_0`–`block_2` (3,840,184 clean rows; 150 households: 118 `Std`, 32 `ToU`) | `ToU` averaged 8.8%–13.2% lower demand across all temperature bands (`Cold < 5 C`: `0.2679` vs `0.2973 kWh`; `Mild`: `0.2607` vs `0.2860 kWh`; `Warm`: `0.2318` vs `0.2672 kWh`) and 6.5% lower during Peak hours (`17:00-20:00`: `0.3538` vs `0.3785 kWh`); persisted 3 Parquet tables to `/analytics`. |
| **Phase 4** | 18 stratified blocks (`24,654,828` clean rows -> `114,406` cohort-hours, `900` households) | Strict chronological 80/20 split (`91,444` train `2011-12-05`–`2013-09-21` / `22,962` test `2013-09-21`–`2014-02-28`); decoupled `823.5 KB` `Spark XGBoost` JSON bundle achieved **`0.000000` max absolute error** against PySpark across 500 holdout rows. |

### Phase 4 Distributed Model Benchmark

| Model | Train RMSE | Test RMSE | Test MAE | Test WAPE | Test R² | Peak RMSE | Overfit Gap | Time |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Spark XGBoost (Selected)** | `0.03571` | **`0.03929`** | **`0.02811`** | **`9.65%`** | **`0.7744`** | **`0.04299`** | `0.0642` | `16.5s` |
| GBT | `0.03379` | `0.04064` | `0.02873` | `9.87%` | `0.7585` | `0.04755` | `0.0970` | `115.0s` |
| Random Forest | `0.04765` | `0.04460` | `0.03574` | `12.28%` | `0.7092` | `0.04821` | `0.0033` | `70.6s` |
| Linear Regression | `0.05337` | `0.04628` | `0.03791` | `13.02%` | `0.6869` | `0.05443` | `-0.0477` | `16.8s` |
| Spark XGBoost (3-Fold CV — Rejected) | `0.03085` | `0.04107` | `0.02842` | `9.76%` | `0.7535` | `0.04633` | `0.1260` | `129.8s` |

## Run Dashboard Locally

The forecasting dashboard runs standalone without Java or PySpark using [streamlit_app/app.py](streamlit_app/app.py) (also deployed at [https://spark-smart-grid-analytics.streamlit.app/](https://spark-smart-grid-analytics.streamlit.app/)):

```bash
pip install -r streamlit_app/requirements.txt
streamlit run streamlit_app/app.py
```

## Contributors

- Ahmed Saad
- Mohamed Abu-elhajjaj
- Shrief Abdelmoati
- Hassan Abdmaged
- Sameh Esam
- Mostafa Mahmoud
