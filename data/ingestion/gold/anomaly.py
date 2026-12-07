"""
data/ingestion/gold/anomaly.py
──────────────────────────────
Silver → Gold anomaly detection layer.

Runs an Isolation Forest over the latest 60 days of Silver to flag stations
and dates where PM2.5, O3 or NO2 readings deviate significantly from the
observed distribution. Results are written to a Gold Delta table at:

    s3://{gold_bucket}/anomaly_alerts

Output schema
─────────────
station_id      str   — unique station / grid-point identifier
station_name    str   — human-readable name
country_code    str   — ISO-3166-1 alpha-2
source          str   — openmeteo | openaq
date            str   — YYYY-MM-DD observation date
partition_date  str   — YYYY-MM-DD (Delta partition key)
pm2_5           float — µg/m³ daily mean
ozone           float — µg/m³ daily mean
nitrogen_dioxide float — µg/m³ daily mean
anomaly_score   float — Isolation Forest score; lower = more anomalous
                        Range: negative (anomaly) to positive (normal)
is_anomaly      int   — 1 if flagged anomalous, 0 otherwise
gold_ts         str   — UTC ISO-8601 write timestamp

Model details
─────────────
Features:  pm2_5, ozone, nitrogen_dioxide (non-null rows only)
Algorithm: sklearn IsolationForest, contamination=0.05
Training:  the latest 60 days of Silver on each run. The newest 14 days
       of flags are rewritten and older rows kept (see window.py).
Sources:   openmeteo and openaq only. WAQI IAQI values are index values,
            not concentration measurements, so they are excluded here.

Minimum rows: if Silver has fewer than 10 usable rows the run is skipped
to avoid fitting a model on noise.
"""

from __future__ import annotations

import os
import time

import numpy as np
import pandas as pd
from deltalake import DeltaTable, write_deltalake
from loguru import logger
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway
from sklearn.ensemble import IsolationForest

from data.ingestion.gold.window import merge_refreshed, read_silver_window
from data.metrics import push_to_grafana
from data.storage import delta_storage_options, table_uri

# ── Config ─────────────────────────────────────────────────────────────────────

_FEATURES = ["pm2_5", "ozone", "nitrogen_dioxide"]
# About 5% of readings are expected to be anomalous.
_CONTAMINATION = 0.05
# Below this many usable rows the fit is skipped.
_MIN_ROWS = 10
_MODEL_SOURCES = {"openmeteo", "openaq"}


def _feature_frame(silver_df: pd.DataFrame) -> pd.DataFrame:
    """Return concentration-compatible rows usable by the anomaly model."""
    source_mask = silver_df["source"].isin(_MODEL_SOURCES)
    excluded_sources = len(silver_df) - int(source_mask.sum())
    if excluded_sources:
        logger.info(
            f"Excluding {excluded_sources} Silver row(s) from source(s) outside "
            f"{sorted(_MODEL_SOURCES)}. WAQI values are IAQI index values, not "
            "pollutant concentrations."
        )
    return silver_df[source_mask].dropna(subset=_FEATURES, how="all").copy()


# ── Entry point ────────────────────────────────────────────────────────────────


def run(silver_df: pd.DataFrame | None = None) -> None:
    storage_opts = delta_storage_options()
    silver_bucket = os.environ.get("MINIO_BUCKET_SILVER", "silver")
    gold_bucket = os.environ.get("MINIO_BUCKET_GOLD", "gold")

    logger.info("Anomaly detection starting.")
    t_start = time.monotonic()

    # ── Load Silver ────────────────────────────────────────────────────────────
    if silver_df is None:
        silver_path = table_uri(f"{silver_bucket}/air_quality")
        try:
            silver_df = read_silver_window(silver_path, storage_opts)
        except Exception as exc:
            raise RuntimeError(f"Cannot read Silver layer: {exc}") from exc

    if silver_df.empty:
        raise RuntimeError("Silver layer is empty — anomaly output cannot be produced.")

    feat_df = _feature_frame(silver_df)
    if len(feat_df) < _MIN_ROWS:
        raise RuntimeError(
            f"Silver has only {len(feat_df)} usable concentration rows "
            f"(< {_MIN_ROWS}); anomaly output cannot be produced."
        )

    # Exclude stations seen on fewer than 2 dates — first-appearance stations
    # have no historical baseline and are systematically flagged as anomalies
    # by Isolation Forest because their pollutant profiles are isolated from
    # the existing distribution (e.g. new WAQI stations on day 1).
    station_date_counts = feat_df.groupby("station_id")["date"].nunique()
    established = station_date_counts[station_date_counts >= 2].index
    excluded = len(feat_df) - feat_df["station_id"].isin(established).sum()
    if excluded:
        logger.info(
            f"Excluding {excluded} row(s) from {(~feat_df['station_id'].isin(established)).sum()} "
            f"first-appearance station(s) — no historical baseline yet."
        )
    feat_df = feat_df[feat_df["station_id"].isin(established)].copy()

    if len(feat_df) < _MIN_ROWS:
        raise RuntimeError(
            f"Only {len(feat_df)} established-station rows remain after filtering "
            f"(< {_MIN_ROWS}); anomaly output cannot be produced."
        )

    logger.info(f"Silver snapshot: {len(feat_df)} rows with pollutant data.")

    # ── Feature matrix (fill NaN with column median) ───────────────────────────
    X = feat_df[_FEATURES].copy()
    for col in _FEATURES:
        X[col] = X[col].fillna(X[col].median())
    X = X.values.astype(np.float64)

    # ── Fit Isolation Forest ───────────────────────────────────────────────────
    model = IsolationForest(
        n_estimators=100,
        contamination=_CONTAMINATION,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X)

    # A lower score is more anomalous. predict() returns -1 for an anomaly.
    scores = model.score_samples(X)
    labels = model.predict(X)

    # ── Build output DataFrame ─────────────────────────────────────────────────
    result = feat_df[
        [
            "station_id",
            "station_name",
            "country_code",
            "source",
            "date",
            "partition_date",
            "pm2_5",
            "ozone",
            "nitrogen_dioxide",
        ]
    ].copy()

    result["anomaly_score"] = scores.round(6)
    result["is_anomaly"] = (labels == -1).astype(int)
    result["gold_ts"] = pd.Timestamp.utcnow().isoformat()

    n_anomalies = result["is_anomaly"].sum()
    logger.info(
        f"Model fit complete — {n_anomalies} anomalies flagged "
        f"({n_anomalies / len(result):.1%} of {len(result)} rows)."
    )

    # ── Write Gold anomaly_alerts ──────────────────────────────────────────────
    anomaly_path = table_uri(f"{gold_bucket}/anomaly_alerts")
    # The model is refit on the window each run, so scores inside the refresh
    # period move with the current distribution while older verdicts stand.
    result = merge_refreshed(anomaly_path, result, storage_opts)
    write_deltalake(
        anomaly_path,
        result,
        mode="overwrite",
        engine="rust",
        storage_options=storage_opts,
        schema_mode="overwrite",
    )
    try:
        DeltaTable(anomaly_path, storage_options=storage_opts).create_checkpoint()
    except Exception as exc:
        logger.warning(f"Anomaly table checkpoint failed (non-fatal): {exc}")

    elapsed = time.monotonic() - t_start
    logger.success(
        f"Anomaly detection complete — {len(result)} rows written, "
        f"{n_anomalies} anomalies, {elapsed:.1f}s"
    )

    push_anomaly_metrics(len(result), n_anomalies, elapsed)


def push_anomaly_metrics(total: int, anomalies: int, elapsed: float) -> None:
    reg = CollectorRegistry()
    Gauge(
        "med_ops_gold_anomaly_rows",
        "Rows processed by anomaly detection",
        [],
        registry=reg,
    ).set(total)
    Gauge(
        "med_ops_gold_anomaly_flags",
        "Anomalous readings flagged by Isolation Forest",
        [],
        registry=reg,
    ).set(anomalies)
    Gauge(
        "med_ops_gold_anomaly_duration_seconds",
        "Wall-clock seconds for anomaly detection",
        [],
        registry=reg,
    ).set(elapsed)

    pushgateway = os.environ.get("PROMETHEUS_PUSHGATEWAY_URL", "http://localhost:9091")
    try:
        push_to_gateway(pushgateway, job="med_ops_gold_anomaly", registry=reg)
    except Exception as exc:
        logger.warning(f"Pushgateway push failed (best-effort): {exc}")
    push_to_grafana(reg, job="med_ops_gold_anomaly")


if __name__ == "__main__":
    run()
