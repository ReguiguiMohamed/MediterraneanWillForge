from datetime import date, timedelta

import pyarrow as pa
import pytest
from deltalake import DeltaTable

from data.ingestion.bronze.base import StorageConfig
from data.ingestion.bronze.openaq_ingestor import OpenAQIngestor


@pytest.mark.parametrize("mode", ["daily", "range"])
@pytest.mark.parametrize("available", ["pm2_5", "pm10", "nitrogen_dioxide", "ozone"])
def test_sparse_pollutants_write_and_append_to_delta(
    tmp_path, monkeypatch, mode, available
):
    table_path = str(tmp_path / "openaq")
    monkeypatch.setattr(OpenAQIngestor, "table_path", property(lambda self: table_path))
    ingestor = OpenAQIngestor(
        StorageConfig("http://localhost:9000", "unused", "unused", "bronze"),
        "http://localhost:9091",
    )
    pollutants = ["pm2_5", "pm10", "nitrogen_dioxide", "ozone"]
    target_date = date(2026, 10, 18)
    station = {
        "station_id": "123",
        "station_name": "Test station",
        "city": "Tunis",
        "country_code": "TN",
        "latitude": 36.8,
        "longitude": 10.2,
    }

    for offset, parameters in enumerate(([available], pollutants)):
        day = target_date + timedelta(days=offset)
        rows = [
            {**station, "parameter": parameter, "value": 12.5, "date": day.isoformat()}
            for parameter in parameters
        ]
        frame = (
            ingestor._build_dataframe(rows, day)
            if mode == "daily"
            else ingestor._build_dataframe_range(rows)
        )
        ingestor._write(frame)

    table = DeltaTable(table_path)
    schema = table.schema().to_pyarrow()
    for pollutant in pollutants:
        assert schema.field(pollutant).type == pa.float64()

    stored = table.to_pandas().sort_values("date").reset_index(drop=True)
    assert len(stored) == 2
    assert stored.loc[0, available] == 12.5
    missing = [pollutant for pollutant in pollutants if pollutant != available]
    assert stored.loc[0, missing].isna().all()
    assert (stored.loc[1, pollutants] == 12.5).all()
    assert stored["station_id"].tolist() == ["123", "123"]
    assert stored["partition_date"].tolist() == [
        target_date.isoformat(),
        (target_date + timedelta(days=1)).isoformat(),
    ]
