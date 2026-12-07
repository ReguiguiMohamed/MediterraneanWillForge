from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from data.geo import near_known_city
from data.storage import read_delta, table_uri

# Chile, Great Britain and the Netherlands are not Mediterranean. They appear only
# in openaq partitions from 2026-03-31 to 2026-05-03, when the OpenAQ ingestor
# still filtered by a `country` string that the v3 API ignored, so it returned
# arbitrary global stations. The countries_id fix ended it; these are dead
# historical rows with numeric station ids.
#
# FR and LY were in this list too, and should not have been: their only rows are
# the Marseille and Tripoli grid points that copernicus_ingestor deliberately
# ingests as Mediterranean cities. Excluding them hid five months of legitimate
# daily data from every chart. Anything added here must be a genuine ingestion
# artefact, not a country that merely looks out of place.
EXCLUDED_COUNTRIES = {"CL", "GB", "NL"}
ANOMALY_MODEL_SOURCES = {"openmeteo", "openaq"}
DEFAULT_PUBLIC_DATE_WINDOW = 45
# WAQI's API terms forbid redistributing its data as an archive, so its rows
# feed the report charts and stay out of the open-data download.
UNPUBLISHABLE_SOURCES = {"waqi"}


def filter_report_countries(df: pd.DataFrame) -> pd.DataFrame:
    """Drop rows that do not belong to the geography this report covers.

    Two unrelated defects, both of which put foreign stations in the output:

    1. Pre-fix OpenAQ partitions carry CL, GB and NL rows (EXCLUDED_COUNTRIES).
       Marseille (FR) and Tripoli (LY) are NOT that — they are real
       Mediterranean grid points and stay.
    2. WAQI city-name searches matched same-named cities elsewhere, filing
       Fairfax County under Egypt and Athens, Georgia under Greece. The
       ingestor now rejects those, but rows written before that fix are still
       in Silver, so they are dropped here by coordinate. WAQI only: other
       sources legitimately cover a whole country, not just the anchor cities.
    """
    if df.empty or "country_code" not in df.columns:
        return df.copy()

    out = df[~df["country_code"].isin(EXCLUDED_COUNTRIES)].copy()

    # WAQI only. OpenAQ and Open-Meteo stations are spread across a whole
    # country by design — Thessaloniki, Volos and Patra are all legitimately
    # far from Athens — so judging them against city anchors would throw away
    # real data. The name-collision bug is specific to WAQI's keyword search.
    if {"latitude", "longitude", "source"} <= set(out.columns):
        keep = [
            src != "waqi" or near_known_city(lat, lon, cc)
            for src, lat, lon, cc in zip(
                out["source"], out["latitude"], out["longitude"], out["country_code"]
            )
        ]
        out = out[keep].copy()

    return out


def filter_anomaly_model_sources(df: pd.DataFrame) -> pd.DataFrame:
    """Keep only sources with concentration-compatible anomaly features."""
    if df.empty or "source" not in df.columns:
        return df.copy()
    return df[df["source"].isin(ANOMALY_MODEL_SOURCES)].copy()


def anomaly_daily_rates(anomalies: pd.DataFrame) -> pd.DataFrame:
    """Return anomaly flags and rate per partition date."""
    anomalies = filter_anomaly_model_sources(anomalies)
    if anomalies.empty:
        return pd.DataFrame(
            columns=["partition_date", "anomaly_flags", "rows", "anomaly_rate_pct"]
        )

    daily = (
        anomalies.groupby("partition_date")["is_anomaly"]
        .agg(anomaly_flags="sum", rows="count")
        .reset_index()
        .sort_values("partition_date")
    )
    daily["anomaly_rate_pct"] = (
        daily["anomaly_flags"] / daily["rows"].where(daily["rows"] > 0) * 100
    ).round(2)
    return daily


def coverage_by_date(summary: pd.DataFrame) -> pd.DataFrame:
    """Return station-day coverage and source mix per partition date."""
    if summary.empty:
        return pd.DataFrame(
            columns=[
                "partition_date",
                "station_days",
                "countries",
                "sources",
                "source_count",
            ]
        )

    grouped = summary.groupby("partition_date")
    coverage = grouped.agg(
        station_days=("station_count", "sum"),
        countries=("country_code", "nunique"),
        source_count=("source", "nunique"),
    ).reset_index()
    source_labels = grouped["source"].apply(
        lambda s: ", ".join(sorted(s.dropna().unique()))
    )
    coverage = coverage.merge(
        source_labels.rename("sources").reset_index(),
        on="partition_date",
        how="left",
    )
    return coverage.sort_values("partition_date").reset_index(drop=True)


def mark_coverage_readiness(
    coverage: pd.DataFrame,
    *,
    lookback: int = 7,
    min_ratio: float = 0.45,
    max_ratio: float = 2.25,
) -> pd.DataFrame:
    """Flag dates whose coverage is comparable to the recent reporting baseline.

    This protects public charts from a partial or source-shifted freshest
    partition without hiding the raw data. Early dates are accepted until a
    lookback baseline exists.
    """
    if coverage.empty:
        return coverage.copy()

    result = coverage.copy().sort_values("partition_date").reset_index(drop=True)
    baselines: list[float | None] = []
    ratios: list[float | None] = []
    ready: list[bool] = []

    for idx, row in result.iterrows():
        prior = result.loc[max(0, idx - lookback) : idx - 1, "station_days"]
        prior = prior[prior > 0]
        if len(prior) < min(3, lookback):
            baselines.append(None)
            ratios.append(None)
            ready.append(True)
            continue

        baseline = float(prior.median())
        ratio = float(row["station_days"] / baseline) if baseline else None
        baselines.append(round(baseline, 2))
        ratios.append(round(ratio, 3) if ratio is not None else None)
        ready.append(ratio is not None and min_ratio <= ratio <= max_ratio)

    result["coverage_baseline_station_days"] = baselines
    result["coverage_ratio"] = ratios
    result["is_reporting_ready"] = ready
    return result


def reporting_dates(summary: pd.DataFrame) -> set[str]:
    """Return partition dates suitable for public charts."""
    coverage = mark_coverage_readiness(coverage_by_date(summary))
    if coverage.empty:
        return set()
    return set(
        coverage.loc[coverage["is_reporting_ready"], "partition_date"].astype(str)
    )


def latest_reporting_dates(
    summary: pd.DataFrame,
    *,
    max_dates: int = DEFAULT_PUBLIC_DATE_WINDOW,
) -> list[str]:
    """Return the latest stable dates for dense public time-series charts.

    Full historical data remains in the lake and diagnostics. This helper only
    limits charts where every additional day adds another axis label or heatmap
    column.
    """
    if max_dates < 1:
        raise ValueError("max_dates must be at least 1")
    return sorted(reporting_dates(summary))[-max_dates:]


def read_gold_table(table: str) -> pd.DataFrame:
    """Read one Gold Delta table using the standard B2/MinIO env vars."""
    gold_bucket = os.environ.get("MINIO_BUCKET_GOLD", "med-ops-mohamed-gold")
    path = table_uri(f"{gold_bucket}/{table}")
    return read_delta(path)


def write_readiness_diagnostics(
    summary: pd.DataFrame,
    anomalies: pd.DataFrame,
    output_path: str | Path,
) -> pd.DataFrame:
    """Write a compact per-date diagnostic CSV for freshness spike analysis."""
    coverage = mark_coverage_readiness(coverage_by_date(summary))
    rates = anomaly_daily_rates(anomalies)
    diagnostics = coverage.merge(rates, on="partition_date", how="left")
    for col in ("anomaly_flags", "rows", "anomaly_rate_pct"):
        if col in diagnostics.columns:
            diagnostics[col] = diagnostics[col].fillna(0)

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    diagnostics.to_csv(output_path, index=False)
    return diagnostics


def write_open_data(tables: dict[str, pd.DataFrame], out_dir: str | Path) -> dict:
    """Write each table as CSV plus a Frictionless datapackage.json describing them."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    resources = []
    for name, df in tables.items():
        if "source" in df.columns:
            df = df[~df["source"].isin(UNPUBLISHABLE_SOURCES)]
        # anomaly_alerts carries a stray pandas index as __index_level_0__.
        df = df.loc[:, ~df.columns.str.startswith("__")]
        df = df.sort_values("partition_date", kind="stable")
        dates = df["partition_date"].astype(str)
        df.to_csv(out_dir / f"{name}.csv", index=False)
        resources.append(
            {
                "name": name,
                "path": f"{name}.csv",
                "format": "csv",
                "mediatype": "text/csv",
                "rows": len(df),
                "first_date": dates.min() if len(df) else None,
                "last_date": dates.max() if len(df) else None,
            }
        )

    package = {
        "name": "mediterranean-air-quality-and-weather",
        "title": "Mediterranean air quality and weather, daily",
        "homepage": "https://github.com/ReguiguiMohamed/MediterraneanWillForge",
        "created": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "licenses": [
            {
                "name": "CC-BY-4.0",
                "path": "https://creativecommons.org/licenses/by/4.0/",
                "title": "Creative Commons Attribution 4.0",
            }
        ],
        "sources": [
            {
                "title": "Weather and air quality data by Open-Meteo.com (CC BY 4.0), "
                "from Copernicus CAMS and ERA5",
                "path": "https://open-meteo.com/",
            },
            {
                "title": "OpenAQ and each station's original data provider, "
                "whose own terms also apply to OpenAQ rows",
                "path": "https://openaq.org/",
            },
        ],
        "resources": resources,
    }
    (out_dir / "datapackage.json").write_text(
        json.dumps(package, indent=2) + "\n", encoding="utf-8"
    )
    return package
