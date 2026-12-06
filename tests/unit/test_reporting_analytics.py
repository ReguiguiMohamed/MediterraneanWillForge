import pandas as pd

from data.reporting.analytics import (
    anomaly_daily_rates,
    coverage_by_date,
    filter_anomaly_model_sources,
    filter_report_countries,
    latest_reporting_dates,
    mark_coverage_readiness,
    reporting_dates,
    write_open_data,
)


def test_anomaly_daily_rates_normalizes_by_rows():
    anomalies = pd.DataFrame(
        {
            "partition_date": ["2026-05-01"] * 10 + ["2026-05-02"] * 100,
            "is_anomaly": [1] + [0] * 9 + [1] * 5 + [0] * 95,
        }
    )

    rates = anomaly_daily_rates(anomalies)

    assert rates.loc[0, "anomaly_flags"] == 1
    assert rates.loc[0, "anomaly_rate_pct"] == 10.0
    assert rates.loc[1, "anomaly_flags"] == 5
    assert rates.loc[1, "anomaly_rate_pct"] == 5.0


def test_anomaly_daily_rates_excludes_waqi_index_values():
    anomalies = pd.DataFrame(
        {
            "partition_date": ["2026-05-01"] * 4,
            "source": ["openmeteo", "openaq", "waqi", "waqi"],
            "is_anomaly": [0, 1, 1, 1],
        }
    )

    rates = anomaly_daily_rates(anomalies)

    assert rates.loc[0, "anomaly_flags"] == 1
    assert rates.loc[0, "rows"] == 2
    assert rates.loc[0, "anomaly_rate_pct"] == 50.0


def test_filter_anomaly_model_sources_keeps_only_concentration_sources():
    anomalies = pd.DataFrame(
        {
            "source": ["openmeteo", "openaq", "waqi"],
            "is_anomaly": [0, 1, 1],
        }
    )

    filtered = filter_anomaly_model_sources(anomalies)

    assert filtered["source"].tolist() == ["openmeteo", "openaq"]


def test_coverage_readiness_flags_large_latest_day_jump():
    coverage = pd.DataFrame(
        {
            "partition_date": [f"2026-05-0{i}" for i in range(1, 8)],
            "station_days": [20, 21, 19, 20, 22, 21, 100],
        }
    )

    marked = mark_coverage_readiness(coverage, lookback=4, max_ratio=2.25)

    assert marked.iloc[-1]["coverage_ratio"] > 4
    assert bool(marked.iloc[-1]["is_reporting_ready"]) is False


def test_reporting_dates_excludes_unready_coverage_date():
    summary = pd.DataFrame(
        {
            "partition_date": [f"2026-05-0{i}" for i in range(1, 8)],
            "country_code": ["TN"] * 7,
            "source": ["openmeteo"] * 7,
            "station_count": [20, 21, 19, 20, 22, 21, 100],
        }
    )

    dates = reporting_dates(summary)

    assert "2026-05-07" not in dates
    assert "2026-05-06" in dates


def test_latest_reporting_dates_keeps_recent_stable_window():
    summary = pd.DataFrame(
        {
            "partition_date": [f"2026-05-{day:02d}" for day in range(1, 11)],
            "country_code": ["TN"] * 10,
            "source": ["openmeteo"] * 10,
            "station_count": [20, 21, 19, 20, 22, 21, 20, 19, 100, 21],
        }
    )

    dates = latest_reporting_dates(summary, max_dates=4)

    assert dates == ["2026-05-06", "2026-05-07", "2026-05-08", "2026-05-10"]
    assert "2026-05-09" not in dates


def test_coverage_by_date_tracks_source_mix():
    summary = pd.DataFrame(
        {
            "partition_date": ["2026-05-01", "2026-05-01", "2026-05-02"],
            "country_code": ["TN", "TN", "MA"],
            "source": ["openmeteo", "waqi", "waqi"],
            "station_count": [1, 3, 4],
        }
    )

    coverage = coverage_by_date(summary)

    assert coverage.loc[0, "station_days"] == 4
    assert coverage.loc[0, "source_count"] == 2
    assert coverage.loc[0, "sources"] == "openmeteo, waqi"


def test_marseille_and_tripoli_are_not_filtered_out():
    """FR and LY are real Mediterranean grid points, not OpenAQ ghosts."""
    df = pd.DataFrame(
        {
            "country_code": ["FR", "LY", "GR", "CL", "GB", "NL"],
            "source": [
                "openmeteo",
                "openmeteo",
                "openaq",
                "openaq",
                "openaq",
                "openaq",
            ],
        }
    )

    kept = set(filter_report_countries(df)["country_code"])

    assert kept == {"FR", "LY", "GR"}, "ghosts dropped, real cities kept"


def test_waqi_name_collisions_are_dropped_but_other_sources_are_not():
    """A Virginia park filed under Egypt goes; a real Greek station stays."""
    df = pd.DataFrame(
        {
            "country_code": ["EG", "GR", "GR", "GR"],
            "source": ["waqi", "waqi", "openaq", "waqi"],
            "station_name": ["Fairfax VA", "Athens Georgia", "VOLOS-1", "Aristotelous"],
            "latitude": [38.773, 33.918, 39.367, 37.988],
            "longitude": [-77.105, -83.344, 22.943, 23.728],
        }
    )

    kept = set(filter_report_countries(df)["station_name"])

    # VOLOS-1 is 200 km from Athens but a genuine OpenAQ station, so it stays.
    assert kept == {"VOLOS-1", "Aristotelous"}


def test_open_data_leaves_out_waqi_rows(tmp_path):
    """WAQI's terms forbid redistribution, so no WAQI row reaches the download."""
    summary = pd.DataFrame(
        {
            "partition_date": ["2026-12-02", "2026-12-01", "2026-12-01"],
            "country_code": ["TN", "TN", "TN"],
            "source": ["openaq", "openmeteo", "waqi"],
            "__index_level_0__": [0, 1, 2],
        }
    )
    weather = pd.DataFrame({"partition_date": ["2026-12-01"], "country_code": ["TN"]})

    package = write_open_data(
        {"daily_country_summary": summary, "daily_country_weather": weather}, tmp_path
    )

    written = pd.read_csv(tmp_path / "daily_country_summary.csv")
    assert "waqi" not in set(written["source"])
    assert "__index_level_0__" not in written.columns
    assert list(written["partition_date"]) == ["2026-12-01", "2026-12-02"]
    assert package["resources"][0] == {
        "name": "daily_country_summary",
        "path": "daily_country_summary.csv",
        "format": "csv",
        "mediatype": "text/csv",
        "rows": 2,
        "first_date": "2026-12-01",
        "last_date": "2026-12-02",
    }
    assert package["resources"][1]["rows"] == 1
    assert (tmp_path / "datapackage.json").exists()
