from __future__ import annotations

import os

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import snowflake.connector
import streamlit as st
from dotenv import load_dotenv


load_dotenv()

st.set_page_config(
    page_title="Climate Data Pipeline",
    page_icon="CA",
    layout="wide",
)


def _setting(name: str, default: str | None = None) -> str | None:
    try:
        if name in st.secrets:
            return str(st.secrets[name])
    except Exception:
        pass
    return os.getenv(name, default)


def _snowflake_connection():
    required_settings = [
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_PASSWORD",
        "SNOWFLAKE_WAREHOUSE",
    ]
    missing = [name for name in required_settings if not _setting(name)]
    if missing:
        st.error(f"Missing required Snowflake settings: {', '.join(missing)}")
        st.stop()

    args = {
        "account": _setting("SNOWFLAKE_ACCOUNT"),
        "user": _setting("SNOWFLAKE_USER"),
        "password": _setting("SNOWFLAKE_PASSWORD"),
        "warehouse": _setting("SNOWFLAKE_WAREHOUSE"),
        "database": _setting("SNOWFLAKE_DATABASE", "CLIMATE_DB"),
        "schema": "MARTS",
    }
    role = _setting("SNOWFLAKE_ROLE")
    if role:
        args["role"] = role
    return snowflake.connector.connect(**args)


@st.cache_data(ttl=3600)
def run_query(query: str) -> pd.DataFrame:
    conn = _snowflake_connection()
    try:
        df = pd.read_sql(query, conn)
    finally:
        conn.close()
    df.columns = [column.lower() for column in df.columns]
    return df


@st.cache_data(ttl=3600)
def load_mart() -> pd.DataFrame:
    df = run_query(
        """
        select *
        from MARTS.MART_CLIMATE_DAILY
        order by date
        """
    )
    df["date"] = pd.to_datetime(df["date"])
    return df


@st.cache_data(ttl=3600)
def load_quality() -> pd.DataFrame:
    df = run_query(
        """
        select *
        from MARTS.MART_CLIMATE_DATA_QUALITY
        order by source_name
        """
    )
    for column in ["min_date", "max_date", "common_window_start", "common_window_end"]:
        df[column] = pd.to_datetime(df[column])
    return df


@st.cache_data(ttl=3600)
def load_features() -> pd.DataFrame:
    df = run_query(
        """
        select *
        from MARTS.MART_CLIMATE_FEATURES_DAILY
        order by date
        """
    )
    df["date"] = pd.to_datetime(df["date"])
    return df


def filter_by_date(df: pd.DataFrame) -> pd.DataFrame:
    min_date = df["date"].min().date()
    max_date = df["date"].max().date()
    selected = st.sidebar.date_input("Date range", value=(min_date, max_date), min_value=min_date, max_value=max_date)
    if isinstance(selected, tuple) and len(selected) == 2:
        start, end = selected
        return df[(df["date"].dt.date >= start) & (df["date"].dt.date <= end)]
    return df


def metric_cards(df: pd.DataFrame) -> None:
    latest = df.sort_values("date").iloc[-1]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Latest full-consensus date", latest["date"].strftime("%Y-%m-%d"))
    c2.metric("Max temp", f"{latest['temperature_max_c']:.1f} C")
    c3.metric("Precipitation", f"{latest['precipitation_mm']:.1f} mm")
    soil = latest.get("soil_moisture_0_to_7cm")
    c4.metric("Soil moisture, 0-7cm", "NA" if pd.isna(soil) else f"{soil:.3f} m3/m3")


def overview(df: pd.DataFrame) -> None:
    st.title("Central Valley Climate Intelligence")
    metric_cards(df)
    st.caption(
        f"California Central Valley | 36.7783, -119.4179 | Fresno station reference: USW00093193 | Analysis window: {df['date'].min().date()} to {df['date'].max().date()}."
    )
    st.caption("The mart uses only dates where Open-Meteo, NASA POWER, and NOAA all overlap, so the plotted records are directly comparable.")
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df["date"], y=df["temperature_max_c"], name="Unified max temp", line={"color": "#1f77b4"}))
    fig.add_trace(go.Bar(x=df["date"], y=df["precipitation_mm"], name="Unified precipitation", yaxis="y2", marker_color="#2ca02c", opacity=0.45))
    fig.update_layout(
        yaxis={"title": "Temperature (C)"},
        yaxis2={"title": "Precipitation (mm)", "overlaying": "y", "side": "right"},
        legend={"orientation": "h"},
        margin={"l": 24, "r": 24, "t": 32, "b": 24},
    )
    st.plotly_chart(fig, use_container_width=True)


def data_quality(df: pd.DataFrame, quality: pd.DataFrame) -> None:
    st.title("Data Quality")
    latest = df.sort_values("date").iloc[-1]
    q = quality.iloc[0]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Common window days", int(q["common_window_days"]))
    c2.metric("Completeness rate", f"{q['completeness_rate']:.0%}")
    c3.metric("Latest consensus date", latest["date"].strftime("%Y-%m-%d"))
    c4.metric("Soil moisture availability", f"{q['soil_moisture_availability_rate']:.0%}")

    display = quality[
        [
            "source_name",
            "min_date",
            "max_date",
            "row_count",
            "source_lag_days_vs_common_window_end",
            "unused_newer_days_beyond_common_window",
            "null_temperature_max_count",
            "null_temperature_min_count",
            "null_precipitation_count",
        ]
    ].copy()
    display["min_date"] = display["min_date"].dt.date
    display["max_date"] = display["max_date"].dt.date
    display = display.rename(
        columns={
            "source_name": "Source",
            "min_date": "Source start",
            "max_date": "Source end",
            "row_count": "Rows",
            "source_lag_days_vs_common_window_end": "Lag vs analysis end",
            "unused_newer_days_beyond_common_window": "Newer days excluded",
            "null_temperature_max_count": "Null max temp",
            "null_temperature_min_count": "Null min temp",
            "null_precipitation_count": "Null precipitation",
        }
    )
    st.subheader("Source Coverage")
    st.caption("Rows are shown before the common-window restriction. Newer days are excluded when another source has not caught up.")
    st.dataframe(display, use_container_width=True, hide_index=True)

    c5, c6 = st.columns(2)
    disagreement = pd.DataFrame(
        {
            "metric": ["Max temperature", "Min temperature"],
            "days": [
                int(q["temperature_max_disagreement_days"]),
                int(q["temperature_min_disagreement_days"]),
            ],
        }
    )
    c5.plotly_chart(
        px.bar(
            disagreement,
            x="metric",
            y="days",
            title="Temperature disagreement days",
            color="metric",
            color_discrete_sequence=["#0b6e99", "#2d6a4f"],
        ),
        use_container_width=True,
    )
    c5.caption("Disagreement means source values differ by more than 2 C. This is expected when comparing gridded model data, reanalysis data, and station observations.")
    coverage = quality[["source_name", "row_count"]]
    coverage = coverage.rename(columns={"source_name": "Source", "row_count": "Rows"})
    c6.plotly_chart(
        px.bar(
            coverage,
            x="Source",
            y="Rows",
            title="Rows by source",
            color="Source",
            color_discrete_sequence=["#0b6e99", "#2d6a4f", "#74c69d"],
        ),
        use_container_width=True,
    )


def temperature_trends(df: pd.DataFrame) -> None:
    st.title("Temperature Trends")
    latest = df.sort_values("date").iloc[-1]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Latest max", f"{latest['temperature_max_c']:.1f} C")
    c2.metric("Latest min", f"{latest['temperature_min_c']:.1f} C")
    c3.metric("7-day average", f"{latest['rolling_7d_avg_temperature_c']:.1f} C")
    c4.metric("Cold events", int(df["extreme_cold_flag"].sum()))
    st.caption("Unified temperature is averaged from the overlapping source records for each date.")
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df["date"], y=df["temperature_max_c"], name="Unified max", line={"color": "#0b6e99"}))
    fig.add_trace(go.Scatter(x=df["date"], y=df["temperature_min_c"], name="Unified min", line={"color": "#4cc9f0"}))
    fig.add_trace(go.Scatter(x=df["date"], y=df["rolling_7d_avg_temperature_c"], name="7-day avg", line={"color": "#2d6a4f", "width": 3}))
    heat = df[df["extreme_heat_flag"] == True]
    cold = df[df["extreme_cold_flag"] == True]
    fig.add_trace(go.Scatter(x=heat["date"], y=heat["temperature_max_c"], mode="markers", name="Extreme heat", marker={"color": "#d62828", "size": 10}))
    fig.add_trace(go.Scatter(x=cold["date"], y=cold["temperature_min_c"], mode="markers", name="Extreme cold", marker={"color": "#4361ee", "size": 10}))
    fig.update_layout(yaxis_title="Temperature (C)", legend={"orientation": "h"}, margin={"l": 24, "r": 24, "t": 32, "b": 24})
    st.plotly_chart(fig, use_container_width=True)


def precipitation_analysis(df: pd.DataFrame) -> None:
    st.title("Precipitation Analysis")
    latest = df.sort_values("date").iloc[-1]
    wettest = df.sort_values("precipitation_mm", ascending=False).iloc[0]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Latest precipitation", f"{latest['precipitation_mm']:.1f} mm")
    c2.metric("Range total", f"{df['precipitation_mm'].sum():.1f} mm")
    c3.metric("Wettest day", wettest["date"].strftime("%Y-%m-%d"))
    c4.metric("Extreme precip days", int(df["extreme_precipitation_flag"].sum()))
    st.caption("Precipitation is reconciled across the common three-source date window.")
    fig = go.Figure()
    fig.add_trace(go.Bar(x=df["date"], y=df["precipitation_mm"], name="Unified daily precipitation", marker_color="#2ca02c"))
    fig.add_trace(go.Scatter(x=df["date"], y=df["rolling_7d_avg_precipitation_mm"], name="7-day avg", line={"color": "#0b6e99", "width": 3}))
    extreme = df[df["extreme_precipitation_flag"] == True]
    fig.add_trace(go.Scatter(x=extreme["date"], y=extreme["precipitation_mm"], mode="markers", name="Extreme precipitation", marker={"color": "#d62828", "size": 10}))
    fig.update_layout(yaxis_title="Precipitation (mm)", legend={"orientation": "h"}, margin={"l": 24, "r": 24, "t": 32, "b": 24})
    st.plotly_chart(fig, use_container_width=True)


def agricultural_variables(df: pd.DataFrame) -> None:
    st.title("Agricultural Variables")
    latest = df.sort_values("date").iloc[-1]
    soil_days = int(df["soil_moisture_0_to_7cm"].notna().sum())
    c1, c2, c3, c4 = st.columns(4)
    soil = latest.get("soil_moisture_0_to_7cm")
    c1.metric("Latest soil moisture", "NA" if pd.isna(soil) else f"{soil:.3f} m3/m3")
    c2.metric("Soil moisture days", f"{soil_days}/{len(df)}")
    c3.metric("Latest ET0", f"{latest['evapotranspiration_mm']:.1f} mm")
    c4.metric("Latest solar radiation", f"{latest['solar_radiation_mj_m2']:.1f} MJ/m2")
    st.caption("Soil moisture is derived from supported Open-Meteo hourly soil layers and is expected to be available for a shorter window than daily weather variables.")
    c1, c2 = st.columns(2)
    c1.plotly_chart(
        px.line(
            df,
            x="date",
            y="soil_moisture_0_to_7cm",
            title="Soil moisture, 0-7cm",
            labels={"date": "Date", "soil_moisture_0_to_7cm": "Volumetric water content (m3/m3)"},
        ),
        use_container_width=True,
    )
    c2.plotly_chart(
        px.line(
            df,
            x="date",
            y="evapotranspiration_mm",
            title="Reference evapotranspiration",
            labels={"date": "Date", "evapotranspiration_mm": "ET0 (mm)"},
        ),
        use_container_width=True,
    )
    st.plotly_chart(
        px.line(
            df,
            x="date",
            y="solar_radiation_mj_m2",
            title="Solar radiation",
            labels={"date": "Date", "solar_radiation_mj_m2": "Solar radiation (MJ/m2)"},
        ),
        use_container_width=True,
    )


def source_comparison(df: pd.DataFrame) -> None:
    st.title("Source Comparison")
    st.caption("This page keeps source-level values visible before reconciliation, which helps diagnose third-party source disagreement.")
    temp_cols = {
        "open_meteo_temperature_max_c": "Open-Meteo",
        "nasa_power_temperature_max_c": "NASA POWER",
        "noaa_temperature_max_c": "NOAA station",
    }
    precip_cols = {
        "open_meteo_precipitation_mm": "Open-Meteo",
        "nasa_power_precipitation_mm": "NASA POWER",
        "noaa_precipitation_mm": "NOAA station",
    }
    c0, c1, c2, c3 = st.columns(4)
    c0.metric("Compared days", len(df))
    c1.metric("Max temp disagreement days", int(df["temperature_max_disagreement_flag"].sum()))
    c2.metric("Min temp disagreement days", int(df["temperature_min_disagreement_flag"].sum()))
    c3.metric("Largest precip spread", f"{(df[list(precip_cols)].max(axis=1) - df[list(precip_cols)].min(axis=1)).max():.1f} mm")

    temp_long = df[["date", *temp_cols.keys()]].rename(columns=temp_cols)
    temp_long = temp_long.melt(id_vars="date", var_name="Source", value_name="Max temperature (C)")
    precip_long = df[["date", *precip_cols.keys()]].rename(columns=precip_cols)
    precip_long = precip_long.melt(id_vars="date", var_name="Source", value_name="Precipitation (mm)")

    c1, c2 = st.columns(2)
    c1.plotly_chart(
        px.line(
            temp_long,
            x="date",
            y="Max temperature (C)",
            color="Source",
            title="Daily max temperature by source",
            color_discrete_sequence=["#0b6e99", "#4cc9f0", "#f4a6a6"],
            labels={"date": "Date"},
        ),
        use_container_width=True,
    )
    c2.plotly_chart(
        px.line(
            precip_long,
            x="date",
            y="Precipitation (mm)",
            color="Source",
            title="Daily precipitation by source",
            color_discrete_sequence=["#0b6e99", "#4cc9f0", "#f4a6a6"],
            labels={"date": "Date"},
        ),
        use_container_width=True,
    )
    flagged = df[(df["temperature_max_disagreement_flag"] == True) | (df["temperature_min_disagreement_flag"] == True)]
    flagged_display = flagged[
        [
            "date",
            "temperature_max_disagreement_flag",
            "temperature_min_disagreement_flag",
            *temp_cols.keys(),
        ]
    ].copy()
    flagged_display["date"] = flagged_display["date"].dt.date
    flagged_display = flagged_display.rename(
        columns={
            "date": "Date",
            "temperature_max_disagreement_flag": "Max temp differs >2 C",
            "temperature_min_disagreement_flag": "Min temp differs >2 C",
            "open_meteo_temperature_max_c": "Open-Meteo max C",
            "nasa_power_temperature_max_c": "NASA POWER max C",
            "noaa_temperature_max_c": "NOAA max C",
        }
    )
    st.subheader("Temperature Disagreement Records")
    st.caption("A disagreement flag does not automatically mean bad data; it marks dates where source products differ enough to require downstream awareness.")
    st.dataframe(
        flagged_display,
        use_container_width=True,
        hide_index=True,
    )


def anomaly_report(df: pd.DataFrame) -> None:
    st.title("Anomaly Report")
    events = []
    for _, row in df.iterrows():
        if row["extreme_heat_flag"]:
            events.append({"date": row["date"].date(), "type": "Extreme heat", "severity": f"{row['temperature_max_c']:.1f} C"})
        if row["extreme_cold_flag"]:
            events.append({"date": row["date"].date(), "type": "Extreme cold", "severity": f"{row['temperature_min_c']:.1f} C"})
        if row["extreme_precipitation_flag"]:
            events.append({"date": row["date"].date(), "type": "Extreme precipitation", "severity": f"{row['precipitation_mm']:.1f} mm"})
    events_df = pd.DataFrame(events)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total events", len(events_df))
    c2.metric("Cold events", 0 if events_df.empty else int((events_df["type"] == "Extreme cold").sum()))
    c3.metric("Heat events", 0 if events_df.empty else int((events_df["type"] == "Extreme heat").sum()))
    c4.metric("Precip events", 0 if events_df.empty else int((events_df["type"] == "Extreme precipitation").sum()))
    st.caption("Events are threshold-based flags within the selected common-window range: heat >35 C, cold <0 C, precipitation >25 mm.")
    if events_df.empty:
        st.info("No extreme events found for the selected date range.")
        return
    events_df = events_df.rename(columns={"date": "Date", "type": "Event type", "severity": "Severity"})
    st.dataframe(events_df, use_container_width=True, hide_index=True)


def model_features(features: pd.DataFrame) -> None:
    st.title("Model Features")
    st.caption("Model-ready rolling features derived from the clean three-source climate mart.")
    latest = features.sort_values("date").iloc[-1]
    longest_dry_spell = int(features["dry_spell_length_days"].max())
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Mean temp", f"{latest['temperature_mean_c']:.1f} C")
    c2.metric("7-day precip", f"{latest['rolling_7d_precipitation_mm']:.1f} mm")
    c3.metric("Current dry spell", f"{int(latest['dry_spell_length_days'])} days")
    c4.metric("Longest dry spell", f"{longest_dry_spell} days")

    fig = go.Figure()
    fig.add_trace(go.Scatter(x=features["date"], y=features["rolling_7d_temperature_mean_c"], name="7-day temp", line={"color": "#0b6e99"}))
    fig.add_trace(go.Scatter(x=features["date"], y=features["rolling_14d_temperature_mean_c"], name="14-day temp", line={"color": "#2d6a4f"}))
    fig.update_layout(yaxis_title="Mean temperature (C)", legend={"orientation": "h"}, margin={"l": 24, "r": 24, "t": 32, "b": 24})
    st.plotly_chart(fig, use_container_width=True)

    c5, c6 = st.columns(2)
    c5.plotly_chart(
        px.bar(
            features,
            x="date",
            y="dry_spell_length_days",
            title="Dry spell length",
            labels={"date": "Date", "dry_spell_length_days": "Dry spell length (days)"},
            color_discrete_sequence=["#74c69d"],
        ),
        use_container_width=True,
    )
    c6.plotly_chart(
        px.line(
            features,
            x="date",
            y="rolling_7d_growing_degree_days_base_10c",
            title="Rolling 7-day growing degree days",
            labels={"date": "Date", "rolling_7d_growing_degree_days_base_10c": "7-day GDD, base 10 C"},
        ),
        use_container_width=True,
    )


def main() -> None:
    st.sidebar.title("Climate Data Pipeline")
    page = st.sidebar.radio(
        "Page",
        [
            "Overview",
            "Temperature Trends",
            "Precipitation Analysis",
            "Agricultural Variables",
            "Source Comparison",
            "Data Quality",
            "Model Features",
            "Anomaly Report",
        ],
    )

    try:
        mart = load_mart()
        quality = load_quality()
        features = load_features()
        df = filter_by_date(mart)
        filtered_features = features[
            (features["date"].dt.date >= df["date"].min().date())
            & (features["date"].dt.date <= df["date"].max().date())
        ]
    except Exception as exc:
        st.error(f"Could not load Snowflake mart data: {exc}")
        st.stop()

    if df.empty:
        st.warning("No rows found for the selected date range.")
        st.stop()

    {
        "Overview": overview,
        "Temperature Trends": temperature_trends,
        "Precipitation Analysis": precipitation_analysis,
        "Agricultural Variables": agricultural_variables,
        "Source Comparison": source_comparison,
        "Data Quality": lambda selected_df: data_quality(selected_df, quality),
        "Model Features": lambda selected_df: model_features(filtered_features),
        "Anomaly Report": anomaly_report,
    }[page](df)


if __name__ == "__main__":
    main()
