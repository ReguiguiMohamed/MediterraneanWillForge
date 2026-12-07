"""The local lake and its B2 snapshots."""

from __future__ import annotations

import shutil

import pandas as pd
import pytest
from deltalake import DeltaTable, write_deltalake

from data import snapshot as lake
from data.storage import delta_storage_options, table_uri


class FakeB2:
    """B2 as a folder: enough to round-trip snapshots without the network."""

    def __init__(self, store):
        self.store = store
        self.downloads = 0

    def names(self, bucket, prefix):
        return sorted(
            p.relative_to(self.store).as_posix()
            for p in self.store.rglob("*")
            if p.is_file() and p.relative_to(self.store).as_posix().startswith(prefix)
        )

    def versions(self, bucket, prefix):
        return [
            {"fileName": n, "fileId": n, "action": "upload"}
            for n in self.names(bucket, prefix)
        ]

    def upload(self, bucket, name, path):
        (self.store / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(path, self.store / name)

    def download(self, bucket, name, dest):
        self.downloads += 1
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(self.store / name, dest)

    def delete(self, name, file_id):
        (self.store / name).unlink()


@pytest.fixture
def b2(tmp_path, monkeypatch):
    fake = FakeB2(tmp_path / "b2")
    fake.store.mkdir()
    monkeypatch.setattr(lake, "B2", lambda: fake)
    monkeypatch.setenv("MINIO_BUCKET_BRONZE", "bronze")
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    return fake


def test_a_local_lake_needs_no_object_store(monkeypatch):
    monkeypatch.setenv("LAKE_ROOT", "/runner/lake/")

    assert table_uri("gold/anomaly_alerts") == "/runner/lake/gold/anomaly_alerts"
    assert delta_storage_options() == {}

    monkeypatch.delenv("LAKE_ROOT")
    assert table_uri("gold/anomaly_alerts") == "s3://gold/anomaly_alerts"


def test_a_snapshot_round_trips_and_a_current_cache_downloads_nothing(
    b2, tmp_path, monkeypatch
):
    root = tmp_path / "lake"
    table = str(root / "gold" / "daily_country_summary")
    write_deltalake(table, pd.DataFrame({"partition_date": ["2026-12-01"], "v": [1]}))

    lake.push()
    shutil.rmtree(root)
    lake.pull()

    assert DeltaTable(table).to_pandas()["v"].tolist() == [1]
    assert b2.downloads == 1

    lake.pull()
    assert b2.downloads == 1


def test_a_stale_cache_is_replaced_by_the_newest_snapshot(b2, tmp_path):
    root = tmp_path / "lake"
    table = str(root / "gold" / "daily_country_summary")
    write_deltalake(table, pd.DataFrame({"v": [1]}))
    lake.push()
    stale = tmp_path / "stale"
    shutil.copytree(root, stale)

    write_deltalake(table, pd.DataFrame({"v": [2]}), mode="append")
    (root / lake.MARKER).unlink()
    b2.upload("bronze", f"{lake.PREFIX}lake-99991231T000000Z.tar.gz", _archive(root))

    shutil.rmtree(root)
    shutil.copytree(stale, root)
    lake.pull()

    assert sorted(DeltaTable(table).to_pandas()["v"]) == [1, 2]


def _archive(root):
    import tarfile

    path = root.parent / "newer.tar.gz"
    with tarfile.open(path, "w:gz") as tar:
        for item in root.iterdir():
            tar.add(item, arcname=item.name)
    return path


def test_push_keeps_only_the_newest_snapshots(b2, tmp_path):
    root = tmp_path / "lake"
    write_deltalake(str(root / "gold" / "t"), pd.DataFrame({"v": [1]}))
    old = tmp_path / "old.tar.gz"
    old.write_bytes(b"")
    for day in range(1, 10):
        b2.upload("bronze", f"{lake.PREFIX}lake-202612{day:02d}T000000Z.tar.gz", old)

    lake.push()

    kept = b2.names("bronze", lake.PREFIX)
    assert len(kept) == lake.KEEP
    assert kept[-1] > f"{lake.PREFIX}lake-20261209"


def test_an_empty_lake_is_never_uploaded(b2, tmp_path):
    (tmp_path / "lake").mkdir()

    with pytest.raises(SystemExit, match="refusing to upload"):
        lake.push()
    assert b2.names("bronze", lake.PREFIX) == []


def test_bootstrap_takes_the_checkpoint_and_the_commits_after_it():
    entries = [
        "00000000000000000003.json",
        "00000000000000000004.json",
        "00000000000000000004.checkpoint.parquet",
        "00000000000000000005.json",
        "_last_checkpoint",
    ]

    assert lake.log_entries_needed(entries, 4) == [
        "00000000000000000004.checkpoint.parquet",
        "00000000000000000005.json",
    ]
    assert lake.log_entries_needed(entries, -1) == [
        "00000000000000000003.json",
        "00000000000000000004.json",
        "00000000000000000005.json",
    ]


def test_every_table_path_goes_through_table_uri():
    """A hard-coded s3:// path would read B2 directly and spend the daily cap."""
    from pathlib import Path

    data = Path(__file__).resolve().parents[2] / "data"
    offenders = [
        p.relative_to(data).as_posix()
        for p in data.rglob("*.py")
        if p.name != "storage.py" and 'f"s3://' in p.read_text(encoding="utf-8")
    ]

    assert offenders == []


def test_pull_builds_the_first_lake_when_b2_has_no_snapshot(b2, monkeypatch):
    calls = []
    monkeypatch.setattr(lake, "bootstrap", lambda: calls.append("bootstrap"))

    lake.pull()

    assert calls == ["bootstrap"]
    assert b2.downloads == 0
