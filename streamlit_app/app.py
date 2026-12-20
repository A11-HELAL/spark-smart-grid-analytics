"""GridPulse London — Smart-Grid Hourly Demand & Dynamic ToU Tariff Simulator."""

from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.model_scorer import load_bundle, predict_batch  # noqa: E402

BUNDLE_PATH = REPO_ROOT / "models" / "model_bundle.json"
METRICS_PATH = REPO_ROOT / "models" / "model_metrics.json"

ACORN_OPTIONS = ["Affluent", "Comfortable", "Adversity"]
SEASON_OPTIONS = ["Winter", "Spring", "Summer", "Autumn"]
DAY_OPTIONS = ["Weekday", "Weekend"]
FLEET_OPTIONS = [1, 100, 1000, 10000]

SEASON_MONTH_MAP = {
    "Winter": 1,
    "Spring": 4,
    "Summer": 7,
    "Autumn": 10,
}

# Illustrative UK flat tariff baseline for order-of-magnitude bill impact
UK_FLAT_RATE_GBP_PER_KWH = 0.142

# Active balanced cohort composition across the 18 stratified HDFS blocks
COHORT_HOUSEHOLD_COUNTS = [
    {"Acorn_grouped": "Affluent", "Std": 150, "ToU": 150},
    {"Acorn_grouped": "Comfortable", "Std": 177, "ToU": 123},
    {"Acorn_grouped": "Adversity", "Std": 196, "ToU": 104},
]

PRESETS: dict[str, dict[str, Any]] = {
    "London Winter Cold Snap": {
        "acorn": "Affluent",
        "season": "Winter",
        "day_profile": "Weekday",
        "temp": 4.0,
        "humidity": 82,
        "wind": 4.5,
        "hour": 20,
    },
    "Mild Spring Weekday": {
        "acorn": "Comfortable",
        "season": "Spring",
        "day_profile": "Weekday",
        "temp": 13.0,
        "humidity": 68,
        "wind": 3.2,
        "hour": 19,
    },
    "Summer Weekend": {
        "acorn": "Comfortable",
        "season": "Summer",
        "day_profile": "Weekend",
        "temp": 23.0,
        "humidity": 55,
        "wind": 2.5,
        "hour": 15,
    },
    "Adversity Winter Peak": {
        "acorn": "Adversity",
        "season": "Winter",
        "day_profile": "Weekday",
        "temp": 2.0,
        "humidity": 88,
        "wind": 5.5,
        "hour": 20,
    },
}


@st.cache_resource
def get_model_bundle() -> dict[str, Any]:
    """Load the exported Spark XGBoost JSON bundle once per server process."""
    return load_bundle(BUNDLE_PATH)


@st.cache_data
def get_model_metrics() -> dict[str, Any]:
    """Load Phase 4 evaluation telemetry, feature importance, and hourly profile."""
    return json.loads(METRICS_PATH.read_text(encoding="utf-8"))


def build_scenario_rows(
    acorn: str,
    season: str,
    day_profile: str,
    temperature: float,
    humidity_pct: int | float,
    wind_speed: float,
) -> list[dict[str, Any]]:
    """Build 48 feature dictionaries (24h Std + 24h ToU) matching model_bundle.json."""
    month_num = SEASON_MONTH_MAP[season]
    is_weekday = day_profile == "Weekday"
    day_of_week = "3" if is_weekday else "1"
    is_weekend = 0 if is_weekday else 1
    humidity_norm = float(humidity_pct) / 100.0
    heating_degree = max(0.0, 18.0 - float(temperature))

    rows: list[dict[str, Any]] = []
    for tariff in ("Std", "ToU"):
        for hour in range(24):
            rows.append(
                {
                    "stdorToU": tariff,
                    "Acorn_grouped": acorn,
                    "season": season,
                    "hour": str(hour),
                    "day_of_week": day_of_week,
                    "month": str(month_num),
                    "is_weekend": is_weekend,
                    "temperature": float(temperature),
                    "humidity": humidity_norm,
                    "windSpeed": float(wind_speed),
                    "heating_degree": heating_degree,
                }
            )
    return rows


def run_24h_forecast(
    bundle: dict[str, Any],
    acorn: str,
    season: str,
    day_profile: str,
    temperature: float,
    humidity_pct: int | float,
    wind_speed: float,
    fleet_size: int = 1,
) -> pd.DataFrame:
    """Score 24-hour Std and ToU demand profiles and scale to the requested fleet."""
    rows_48 = build_scenario_rows(
        acorn=acorn,
        season=season,
        day_profile=day_profile,
        temperature=temperature,
        humidity_pct=humidity_pct,
        wind_speed=wind_speed,
    )
    preds = [max(0.0, float(p)) for p in predict_batch(rows_48, bundle)]
    std_kwh = preds[:24]
    tou_kwh = preds[24:]

    scale = (fleet_size / 1000.0) if fleet_size >= 1000 else float(fleet_size)
    std_load = [v * scale for v in std_kwh]
    tou_load = [v * scale for v in tou_kwh]
    delta_pct = [
        ((t - s) / s * 100.0) if s > 0.0 else 0.0
        for s, t in zip(std_kwh, tou_kwh)
    ]

    return pd.DataFrame(
        {
            "hour": list(range(24)),
            "std_kwh": std_kwh,
            "tou_kwh": tou_kwh,
            "std_load": std_load,
            "tou_load": tou_load,
            "shaved_load": [s - t for s, t in zip(std_load, tou_load)],
            "tou_delta_pct": delta_pct,
        }
    )


def make_forecast_figure(
    forecast_df: pd.DataFrame,
    selected_hour: int,
    unit_label: str,
) -> go.Figure:
    """Create the interactive 24-hour Std vs ToU demand Plotly chart."""
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=forecast_df["hour"],
            y=forecast_df["std_load"],
            mode="lines",
            name="Standard Flat (Std)",
            line=dict(color="#22D3EE", width=3, shape="spline"),
            fill="tozeroy",
            fillcolor="rgba(34, 211, 238, 0.10)",
            hovertemplate=f"Std: %{{y:.3f}} {unit_label}<extra></extra>",
        )
    )
    fig.add_trace(
        go.Scatter(
            x=forecast_df["hour"],
            y=forecast_df["tou_load"],
            mode="lines",
            name="Dynamic ToU",
            line=dict(color="#10B981", width=3, shape="spline"),
            fill="tozeroy",
            fillcolor="rgba(16, 185, 129, 0.10)",
            hovertemplate=f"ToU: %{{y:.3f}} {unit_label}<extra></extra>",
        )
    )
    fig.add_vrect(
        x0=17,
        x1=21,
        fillcolor="rgba(245, 158, 11, 0.12)",
        line_width=0,
        annotation_text="Peak 17–21h",
        annotation_position="top left",
        annotation_font_color="#F59E0B",
    )
    fig.add_vline(
        x=selected_hour,
        line_dash="dash",
        line_color="#F59E0B",
        line_width=2,
        annotation_text=f"{selected_hour:02d}:00",
        annotation_position="top right",
        annotation_font_color="#F59E0B",
    )
    fig.update_layout(
        title="24-Hour Tariff Load Response Curve",
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        hovermode="x unified",
        margin=dict(l=16, r=16, t=48, b=16),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1.0),
        xaxis=dict(
            title="Hour of Day (UTC/GMT)",
            tickmode="linear",
            tick0=0,
            dtick=2,
            range=[0, 23],
            gridcolor="rgba(148, 163, 184, 0.14)",
        ),
        yaxis=dict(
            title=f"Demand ({unit_label})",
            rangemode="tozero",
            gridcolor="rgba(148, 163, 184, 0.14)",
        ),
    )
    return fig


def make_benchmark_figure(
    benchmark_df: pd.DataFrame,
    metric_col: str,
    metric_label: str,
) -> go.Figure:
    """Plot distributed Spark MLlib model comparison bars for the selected metric."""
    colors = [
        "#10B981" if row["status"] == "winner" else ("#F43F5E" if row["status"] == "rejected" else "#22D3EE")
        for _, row in benchmark_df.iterrows()
    ]
    fmt = ".2f" if metric_col in {"test_wape_pct", "time_s"} else ".4f"

    fig = go.Figure(
        go.Bar(
            x=benchmark_df["model"],
            y=benchmark_df[metric_col],
            marker_color=colors,
            text=[f"{v:{fmt}}" for v in benchmark_df[metric_col]],
            textposition="outside",
            hovertemplate="%{x}: %{y:" + fmt + "}<extra></extra>",
        )
    )
    fig.update_layout(
        title=f"Model Benchmark — {metric_label}",
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=16, r=16, t=48, b=24),
        xaxis=dict(title="", gridcolor="rgba(148, 163, 184, 0.10)"),
        yaxis=dict(title=metric_label, gridcolor="rgba(148, 163, 184, 0.14)"),
    )
    return fig


def make_importance_figure(
    importance: dict[str, float],
    zoom_non_hour: bool,
) -> go.Figure:
    """Plot grouped XGBoost gain importance, with optional zoom excluding hour."""
    items = [
        (feat, val * 100.0)
        for feat, val in importance.items()
        if not (zoom_non_hour and feat == "hour")
    ]
    items.sort(key=lambda pair: pair[1])
    labels = [pair[0] for pair in items]
    values = [pair[1] for pair in items]

    fig = go.Figure(
        go.Bar(
            x=values,
            y=labels,
            orientation="h",
            marker_color="#22D3EE",
            text=[f"{v:.2f}%" for v in values],
            textposition="outside",
            hovertemplate="%{y}: %{x:.2f}%<extra></extra>",
        )
    )
    fig.update_layout(
        title="Grouped Gain Importance" + (" (Excl. hour)" if zoom_non_hour else ""),
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=16, r=40, t=48, b=16),
        xaxis=dict(title="Gain Share (%)", gridcolor="rgba(148, 163, 184, 0.14)"),
        yaxis=dict(title="", gridcolor="rgba(148, 163, 184, 0.10)"),
    )
    return fig


def make_historical_figure(hourly_actual: list[dict[str, Any]]) -> go.Figure:
    """Plot empirical 24-hour mean demand across the 114,406 cleaned cohort-hours."""
    df = pd.DataFrame(hourly_actual)
    std_df = df[df["stdorToU"] == "Std"].sort_values("hour")
    tou_df = df[df["stdorToU"] == "ToU"].sort_values("hour")

    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=std_df["hour"],
            y=std_df["avg_energy_kwh"],
            mode="lines+markers",
            name="Historical Std",
            line=dict(color="#22D3EE", width=2.5),
        )
    )
    fig.add_trace(
        go.Scatter(
            x=tou_df["hour"],
            y=tou_df["avg_energy_kwh"],
            mode="lines+markers",
            name="Historical ToU",
            line=dict(color="#10B981", width=2.5),
        )
    )
    fig.add_vrect(
        x0=17,
        x1=21,
        fillcolor="rgba(245, 158, 11, 0.12)",
        line_width=0,
        annotation_text="Peak 17–21h",
        annotation_position="top left",
        annotation_font_color="#F59E0B",
    )
    fig.update_layout(
        title="Empirical 24-Hour Load Profile (Std vs ToU)",
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        hovermode="x unified",
        margin=dict(l=16, r=16, t=48, b=16),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1.0),
        xaxis=dict(title="Hour of Day", dtick=2, range=[0, 23], gridcolor="rgba(148, 163, 184, 0.14)"),
        yaxis=dict(title="Mean Energy (kWh/h)", rangemode="tozero", gridcolor="rgba(148, 163, 184, 0.14)"),
    )
    return fig


def make_cohort_figure() -> go.Figure:
    """Plot stacked household counts per ACORN group and tariff plan."""
    df = pd.DataFrame(COHORT_HOUSEHOLD_COUNTS)
    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            x=df["Acorn_grouped"],
            y=df["Std"],
            name="Standard Flat (Std)",
            marker_color="#22D3EE",
            text=df["Std"],
            textposition="inside",
        )
    )
    fig.add_trace(
        go.Bar(
            x=df["Acorn_grouped"],
            y=df["ToU"],
            name="Dynamic ToU",
            marker_color="#10B981",
            text=df["ToU"],
            textposition="inside",
        )
    )
    fig.update_layout(
        title="Stratified Household Balance (900 Households / 18 Blocks)",
        barmode="stack",
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=16, r=16, t=48, b=16),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1.0),
        xaxis=dict(title="", gridcolor="rgba(148, 163, 184, 0.10)"),
        yaxis=dict(title="Households", gridcolor="rgba(148, 163, 184, 0.14)"),
    )
    return fig


def _init_session_state() -> None:
    """Initialize default simulator state once and guard against None pill deselection."""
    default = PRESETS["London Winter Cold Snap"]
    defaults: dict[str, Any] = {
        "acorn": default["acorn"],
        "_last_acorn": default["acorn"],
        "season": default["season"],
        "_last_season": default["season"],
        "day_profile": default["day_profile"],
        "_last_day_profile": default["day_profile"],
        "temp": default["temp"],
        "humidity": default["humidity"],
        "wind": default["wind"],
        "hour": default["hour"],
        "fleet_size": 1000,
        "_last_fleet_size": 1000,
    }
    for key, val in defaults.items():
        if key not in st.session_state:
            st.session_state[key] = val

    # Restore previous selection if a user clicked an active segmented control pill
    for widget_key, fallback_key in (
        ("acorn", "_last_acorn"),
        ("season", "_last_season"),
        ("day_profile", "_last_day_profile"),
        ("fleet_size", "_last_fleet_size"),
    ):
        if st.session_state.get(widget_key) is None:
            st.session_state[widget_key] = st.session_state[fallback_key]


def _apply_preset(preset_name: str) -> None:
    """Apply a scenario preset inside an on_click callback before widget rerun."""
    preset = PRESETS[preset_name]
    for key in ("acorn", "season", "day_profile", "temp", "humidity", "wind", "hour"):
        st.session_state[key] = preset[key]
    st.session_state["_last_acorn"] = preset["acorn"]
    st.session_state["_last_season"] = preset["season"]
    st.session_state["_last_day_profile"] = preset["day_profile"]


def _guard_pill(value: Any, fallback_key: str) -> Any:
    """Ensure segmented controls never propagate None when an active pill is clicked."""
    if value is not None:
        st.session_state[fallback_key] = value
        return value
    return st.session_state[fallback_key]


def _render_simulator_tab(bundle: dict[str, Any], metrics: dict[str, Any]) -> None:
    st.caption("Scenario Presets")
    preset_cols = st.columns(len(PRESETS))
    for col, preset_name in zip(preset_cols, PRESETS):
        col.button(
            preset_name,
            on_click=_apply_preset,
            args=(preset_name,),
            width="stretch",
        )

    col_ctrl, col_viz = st.columns([1.0, 2.3], gap="large")

    with col_ctrl:
        st.subheader("Scenario Parameters")
        acorn_raw = st.segmented_control(
            "ACORN Cohort",
            options=ACORN_OPTIONS,
            key="acorn",
            width="stretch",
        )
        acorn = _guard_pill(acorn_raw, "_last_acorn")

        season_raw = st.segmented_control(
            "Season",
            options=SEASON_OPTIONS,
            key="season",
            width="stretch",
        )
        season = _guard_pill(season_raw, "_last_season")

        day_raw = st.segmented_control(
            "Day Profile",
            options=DAY_OPTIONS,
            key="day_profile",
            width="stretch",
        )
        day_profile = _guard_pill(day_raw, "_last_day_profile")

        temp = st.slider(
            "Ambient Temperature (°C)",
            min_value=-2.0,
            max_value=30.0,
            step=0.5,
            key="temp",
        )
        humidity = st.slider(
            "Relative Humidity (%)",
            min_value=35,
            max_value=95,
            step=1,
            key="humidity",
        )
        wind = st.slider(
            "Wind Speed (m/s)",
            min_value=0.5,
            max_value=12.0,
            step=0.5,
            key="wind",
        )
        selected_hour = st.slider(
            "Inspect Hour",
            min_value=0,
            max_value=23,
            step=1,
            key="hour",
        )
        fleet_raw = st.segmented_control(
            "Grid Aggregation Scale (Households)",
            options=FLEET_OPTIONS,
            format_func=lambda x: f"{x:,}",
            key="fleet_size",
            width="stretch",
        )
        fleet_size = int(_guard_pill(fleet_raw, "_last_fleet_size"))

        heating_deg = max(0.0, 18.0 - float(temp))
        month_num = SEASON_MONTH_MAP[season]
        st.caption(
            f"Derived features: `heating_degree = {heating_deg:.1f}°C` · "
            f"`month = {month_num}` · `humidity = {humidity / 100.0:.2f}`"
        )

    forecast_df = run_24h_forecast(
        bundle=bundle,
        acorn=acorn,
        season=season,
        day_profile=day_profile,
        temperature=temp,
        humidity_pct=humidity,
        wind_speed=wind,
        fleet_size=fleet_size,
    )

    is_mwh = fleet_size >= 1000
    power_unit = "MWh/h" if is_mwh else "kWh/h"
    energy_unit = "MWh" if is_mwh else "kWh"
    daily_unit = "MWh/day" if is_mwh else "kWh/day"

    hour_row = forecast_df.loc[forecast_df["hour"] == selected_hour].iloc[0]
    std_at_h = float(hour_row["std_load"])
    tou_at_h = float(hour_row["tou_load"])
    delta_at_h_pct = float(hour_row["tou_delta_pct"])

    peak_df = forecast_df[forecast_df["hour"].between(17, 20)]
    std_peak_sum = float(peak_df["std_load"].sum())
    tou_peak_sum = float(peak_df["tou_load"].sum())
    peak_saved = std_peak_sum - tou_peak_sum
    peak_shaving_pct = (peak_saved / std_peak_sum * 100.0) if std_peak_sum > 0.0 else 0.0

    std_daily_kwh = float(forecast_df["std_kwh"].sum()) * fleet_size
    tou_daily_kwh = float(forecast_df["tou_kwh"].sum()) * fleet_size
    daily_saved_kwh = std_daily_kwh - tou_daily_kwh
    monthly_gbp_saved = daily_saved_kwh * 30.0 * UK_FLAT_RATE_GBP_PER_KWH
    tou_daily_disp = tou_daily_kwh / 1000.0 if is_mwh else tou_daily_kwh

    winner_name = metrics["winning_model"]
    winner_row = next(
        row for row in metrics["benchmark_table"] if row["model"] == winner_name
    )

    with col_viz:
        kpi_cols = st.columns(4)
        kpi_cols[0].metric(
            label=f"Hour {selected_hour:02d}:00 Load (Std)",
            value=f"{std_at_h:.3f} {power_unit}",
            delta=f"{delta_at_h_pct:+.1f}% ToU ({tou_at_h:.3f} {power_unit})",
            delta_color="inverse",
            border=True,
        )
        kpi_cols[1].metric(
            label="Peak Shaving (17–21h)",
            value=f"{peak_shaving_pct:+.1f}%",
            delta=f"{peak_saved:+.2f} {energy_unit} / evening",
            border=True,
        )
        kpi_cols[2].metric(
            label=f"24h ToU Fleet ({fleet_size:,} HH)",
            value=f"{tou_daily_disp:,.2f} {daily_unit}",
            delta=f"£{monthly_gbp_saved:,.2f}/mo @ {UK_FLAT_RATE_GBP_PER_KWH * 100:.1f}p/kWh",
            border=True,
        )
        kpi_cols[3].metric(
            label="Active Model Telemetry",
            value=f"WAPE {winner_row['test_wape_pct']:.2f}%",
            delta=f"Test R² {winner_row['test_r2']:.4f}",
            delta_color="off",
            border=True,
        )

        fig = make_forecast_figure(
            forecast_df=forecast_df,
            selected_hour=selected_hour,
            unit_label=power_unit,
        )
        st.plotly_chart(fig, width="stretch")

        if heating_deg >= 12.0:
            st.warning(
                f"Cold-weather heating stress (`heating_degree = {heating_deg:.1f}°C`) elevates "
                f"{acorn} evening demand to {std_at_h:.3f} {power_unit} at {selected_hour:02d}:00. "
                f"Dynamic ToU shifts {peak_shaving_pct:.1f}% ({peak_saved:+.2f} {energy_unit}) across 17–21h."
            )
        elif peak_shaving_pct >= 5.0:
            st.success(
                f"Dynamic ToU delivers strong evening peak shaving ({peak_shaving_pct:.1f}%, saving "
                f"{peak_saved:.2f} {energy_unit} across 17–21h) for {fleet_size:,} {acorn} households."
            )
        else:
            st.info(
                f"Moderate demand regime for {acorn} ({season}, {day_profile}): peak ToU impact is "
                f"{peak_shaving_pct:+.1f}% ({peak_saved:+.2f} {energy_unit} over 17–21h)."
            )

        with st.expander("Inspect 24-Hour Forecast Data & Export CSV"):
            export_df = forecast_df.rename(
                columns={
                    "hour": "Hour",
                    "std_kwh": "Std (kWh/h per HH)",
                    "tou_kwh": "ToU (kWh/h per HH)",
                    "std_load": f"Std Fleet ({power_unit})",
                    "tou_load": f"ToU Fleet ({power_unit})",
                    "shaved_load": f"Peak Shaved ({power_unit})",
                    "tou_delta_pct": "ToU Change (%)",
                }
            )
            st.dataframe(
                export_df,
                width="stretch",
                hide_index=True,
                column_config={
                    "Std (kWh/h per HH)": st.column_config.NumberColumn(format="%.4f"),
                    "ToU (kWh/h per HH)": st.column_config.NumberColumn(format="%.4f"),
                    f"Std Fleet ({power_unit})": st.column_config.NumberColumn(format="%.3f"),
                    f"ToU Fleet ({power_unit})": st.column_config.NumberColumn(format="%.3f"),
                    f"Peak Shaved ({power_unit})": st.column_config.NumberColumn(format="%.3f"),
                    "ToU Change (%)": st.column_config.NumberColumn(format="%.2f%%"),
                },
            )
            st.download_button(
                label="Download 24-Hour Forecast CSV",
                data=export_df.to_csv(index=False).encode("utf-8"),
                file_name=f"gridpulse_{acorn.lower()}_{season.lower()}_{day_profile.lower()}.csv",
                mime="text/csv",
            )


def _render_benchmark_tab(metrics: dict[str, Any]) -> None:
    metric_map = {
        "Test RMSE": "test_rmse",
        "Test WAPE (%)": "test_wape_pct",
        "Test R²": "test_r2",
        "Peak RMSE": "test_peak_rmse",
        "Training Time (s)": "time_s",
    }

    ctrl_left, ctrl_right = st.columns([2.0, 1.0])
    with ctrl_left:
        metric_choice = st.segmented_control(
            "Benchmark Comparison Metric",
            options=list(metric_map.keys()),
            default="Test RMSE",
            key="bench_metric",
        ) or "Test RMSE"
    with ctrl_right:
        show_cv = st.checkbox(
            "Show Rejected 3-Fold CV Candidate",
            value=True,
            key="show_cv_candidate",
        )

    winner_name = metrics["winning_model"]
    rows = []
    for row in metrics["benchmark_table"]:
        entry = dict(row)
        entry["status"] = "winner" if row["model"] == winner_name else "baseline"
        rows.append(entry)

    if show_cv and metrics.get("tuned_metrics"):
        cv_row = dict(metrics["tuned_metrics"])
        cv_row["model"] = f"{cv_row['model']} (3-Fold CV - Rejected)"
        cv_row["status"] = "rejected"
        rows.append(cv_row)

    bench_df = pd.DataFrame(rows)

    chart_left, chart_right = st.columns(2, gap="large")
    with chart_left:
        st.plotly_chart(
            make_benchmark_figure(bench_df, metric_map[metric_choice], metric_choice),
            width="stretch",
        )
    with chart_right:
        zoom_non_hour = st.toggle(
            "Zoom Non-Hour Drivers",
            value=False,
            key="zoom_non_hour",
        )
        st.plotly_chart(
            make_importance_figure(metrics["feature_importance"], zoom_non_hour),
            width="stretch",
        )

    ds = metrics["dataset_summary"]
    st.subheader("Verified Chronological Evaluation Table")
    st.caption(
        f"Train window: `{ds['train_date_range'][0]}` to `{ds['train_date_range'][1]}` ({ds['train_rows']:,} rows) · "
        f"Holdout test: `{ds['test_date_range'][0]}` to `{ds['test_date_range'][1]}` ({ds['test_rows']:,} rows)"
    )

    display_df = bench_df.drop(columns=["status"]).rename(
        columns={
            "model": "Model",
            "train_rmse": "Train RMSE",
            "test_rmse": "Test RMSE",
            "test_mae": "Test MAE",
            "test_wape_pct": "Test WAPE (%)",
            "test_r2": "Test R²",
            "test_peak_rmse": "Peak RMSE",
            "overfitting_gap": "Overfitting Gap",
            "time_s": "Train Time (s)",
        }
    )
    st.dataframe(
        display_df,
        width="stretch",
        hide_index=True,
        column_config={
            "Train RMSE": st.column_config.NumberColumn(format="%.4f"),
            "Test RMSE": st.column_config.NumberColumn(format="%.4f"),
            "Test MAE": st.column_config.NumberColumn(format="%.4f"),
            "Test WAPE (%)": st.column_config.NumberColumn(format="%.2f%%"),
            "Test R²": st.column_config.NumberColumn(format="%.4f"),
            "Peak RMSE": st.column_config.NumberColumn(format="%.4f"),
            "Overfitting Gap": st.column_config.NumberColumn(format="%.4f"),
            "Train Time (s)": st.column_config.NumberColumn(format="%.2f s"),
        },
    )

    st.subheader("Q1 Evaluation Methodology")
    m1, m2, m3 = st.columns(3, gap="medium")
    with m1:
        st.markdown("**Zero Temporal Leakage**")
        st.caption(
            f"Strict chronological 80/20 split using the `{ds['train_date_range'][1]}` cutoff "
            f"separates {ds['train_rows']:,} training cohort-hours from {ds['test_rows']:,} future holdout hours."
        )
    with m2:
        st.markdown("**Automatic CV Overfit Guard**")
        tuned = metrics["tuned_metrics"]
        st.caption(
            f"3-fold CV candidate (Test RMSE `{tuned['test_rmse']:.4f}`, gap `{tuned['overfitting_gap']:.4f}`, "
            f"`{tuned['time_s']:.1f}s`) degraded holdout error and was rejected in favor of untuned "
            f"{winner_name} (`{winner_row_val(metrics, 'test_rmse'):.4f}`)."
        )
    with m3:
        st.markdown("**Decoupled Zero-Java 0.000 Parity**")
        st.caption(
            f"Exported Spark `PipelineModel` stages (`StringIndexer`, `OneHotEncoder(dropLast=True)`, and "
            f"`XGBoost 3.4.1`) match Spark predictions within `max_abs_diff = {ds['parity_max_abs_diff']:.6f}` across 500 holdout rows."
        )


def winner_row_val(metrics: dict[str, Any], field: str) -> float:
    winner_name = metrics["winning_model"]
    for row in metrics["benchmark_table"]:
        if row["model"] == winner_name:
            return float(row[field])
    return 0.0


def _render_telemetry_tab(metrics: dict[str, Any]) -> None:
    ds = metrics["dataset_summary"]
    start_dt = datetime.strptime(ds["train_date_range"][0], "%Y-%m-%d %H:%M:%S")
    end_dt = datetime.strptime(ds["test_date_range"][1], "%Y-%m-%d %H:%M:%S")
    total_hours = int((end_dt - start_dt).total_seconds() // 3600) + 1
    coverage_pct = ds["hourly_ml_rows"] / (total_hours * 6) * 100.0
    bundle_kb = BUNDLE_PATH.stat().st_size / 1024.0

    kpi_cols = st.columns(4)
    kpi_cols[0].metric(
        label="Clean Meter Rows",
        value=f"{ds['clean_meter_rows']:,}",
        delta="HDFS Snappy Parquet",
        delta_color="off",
        border=True,
    )
    kpi_cols[1].metric(
        label="Balanced Households",
        value="900",
        delta="300 / ACORN tier · 18 blocks",
        delta_color="off",
        border=True,
    )
    kpi_cols[2].metric(
        label="Cohort-Hour Matrix",
        value=f"{ds['hourly_ml_rows']:,}",
        delta=f"{coverage_pct:.2f}% temporal coverage",
        delta_color="off",
        border=True,
    )
    kpi_cols[3].metric(
        label="Exported Bundle Size",
        value=f"{bundle_kb:.1f} KB",
        delta="Zero Java / Spark Runtime",
        delta_color="off",
        border=True,
    )

    chart_left, chart_right = st.columns(2, gap="large")
    with chart_left:
        st.plotly_chart(
            make_historical_figure(metrics["hourly_actual_profile"]),
            width="stretch",
        )
    with chart_right:
        st.plotly_chart(make_cohort_figure(), width="stretch")

    st.subheader("Selected 18 Stratified HDFS Blocks")
    blocks_by_acorn = ds["selected_blocks_by_acorn"]
    block_cols = st.columns(len(blocks_by_acorn))
    for col, (acorn_group, block_ids) in zip(block_cols, blocks_by_acorn.items()):
        with col:
            st.markdown(f"**{acorn_group}** ({len(block_ids)} blocks)")
            st.code(", ".join(block_ids), language=None)


def main() -> None:
    st.set_page_config(
        page_title="GridPulse London | Smart-Grid Demand Forecaster",
        page_icon="⚡",
        layout="wide",
    )
    st.markdown(
        """
        <style>
        .block-container { padding-top: 1.5rem; padding-bottom: 2rem; }
        [data-testid="stMetricValue"] { font-variant-numeric: tabular-nums; }
        </style>
        """,
        unsafe_allow_html=True,
    )

    _init_session_state()
    bundle = get_model_bundle()
    metrics = get_model_metrics()
    ds = metrics["dataset_summary"]

    st.title("⚡ GridPulse London")
    st.markdown("**Smart-Grid Hourly Demand Forecasting & Dynamic ToU Tariff Simulator**")
    st.caption(
        f"{metrics['winning_model']} · {ds['parity_max_abs_diff']:.6f} Parity Verified · "
        f"{ds['clean_meter_rows'] / 1e6:.2f}M Readings -> {ds['hourly_ml_rows']:,} Cohort-Hours"
    )

    tab_sim, tab_bench, tab_telemetry = st.tabs(
        [
            "Demand Simulator",
            "Model Benchmark & Q1 Audit",
            "Cohort & Pipeline Telemetry",
        ]
    )
    with tab_sim:
        _render_simulator_tab(bundle, metrics)
    with tab_bench:
        _render_benchmark_tab(metrics)
    with tab_telemetry:
        _render_telemetry_tab(metrics)


if __name__ == "__main__":
    main()
