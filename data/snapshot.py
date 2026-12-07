"""
data/snapshot.py
────────────────
The lake lives on local disk. B2 keeps snapshots of it.

The B2 account caps downloads (Class B) at 2,500 a day and leaves uploads
unlimited. A Delta lake read straight from B2 pays one download per object it
touches, at least one per partition, and every backfill, rebuild or second run
in a day hit that cap. So the pipeline works on a local copy under LAKE_ROOT,
the CI cache carries it from run to run, and each run uploads the whole lake to
B2 as one archive. B2 is read only when the cache misses, and then once.

    python -m data.snapshot pull        restore the newest snapshot, unless
                                        the local copy already is it, or
                                        bootstrap when B2 has none yet
    python -m data.snapshot push        tidy the tables, archive the lake,
                                        upload it, keep the newest KEEP
    python -m data.snapshot bootstrap   one-off: copy the live tables out of
                                        the legacy lake B2 served before

Calls go through B2's native API, whose calls each have a documented class:
listing is Class C, a download Class B, uploads and deletes Class A.
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import tarfile
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha1
from pathlib import Path
from urllib.parse import quote

import requests
from deltalake import DeltaTable
from loguru import logger

_AUTH_URL = "https://api.backblazeb2.com/b2api/v2/b2_authorize_account"
PREFIX = "_lake/"
KEEP = 7
MARKER = ".snapshot"
BUCKET_VARS = ("MINIO_BUCKET_BRONZE", "MINIO_BUCKET_SILVER", "MINIO_BUCKET_GOLD")
# The bootstrap must finish inside one day's download cap, with room for the
# authorisation and listing calls around it.
BOOTSTRAP_BUDGET = 2_300


class B2:
    """The handful of B2 native calls the snapshots need."""

    def __init__(self) -> None:
        resp = requests.get(
            _AUTH_URL,
            auth=(os.environ["MINIO_ACCESS_KEY"], os.environ["MINIO_SECRET_KEY"]),
            timeout=30,
        )
        resp.raise_for_status()
        auth = resp.json()
        self.account = auth["accountId"]
        self.api = auth["apiUrl"]
        self.downloads = auth["downloadUrl"]
        self.http = requests.Session()
        self.http.headers["Authorization"] = auth["authorizationToken"]
        self._bucket_ids: dict[str, str] = {}

    def _call(self, name: str, **body) -> dict:
        resp = self.http.post(f"{self.api}/b2api/v2/{name}", json=body, timeout=60)
        resp.raise_for_status()
        return resp.json()

    def bucket_id(self, bucket: str) -> str:
        if bucket not in self._bucket_ids:
            found = self._call(
                "b2_list_buckets", accountId=self.account, bucketName=bucket
            )["buckets"]
            if not found:
                raise SystemExit(f"B2 bucket {bucket} not found.")
            self._bucket_ids[bucket] = found[0]["bucketId"]
        return self._bucket_ids[bucket]

    def versions(self, bucket: str, prefix: str) -> list[dict]:
        """Every stored version under prefix, hidden ones included."""
        files, start = [], {}
        while True:
            page = self._call(
                "b2_list_file_versions",
                bucketId=self.bucket_id(bucket),
                prefix=prefix,
                maxFileCount=1000,
                **start,
            )
            files += page["files"]
            if not page.get("nextFileName"):
                return files
            start = {
                "startFileName": page["nextFileName"],
                "startFileId": page["nextFileId"],
            }

    def names(self, bucket: str, prefix: str) -> list[str]:
        """Current file names under prefix."""
        names, start = [], {}
        while True:
            page = self._call(
                "b2_list_file_names",
                bucketId=self.bucket_id(bucket),
                prefix=prefix,
                maxFileCount=1000,
                **start,
            )
            names += [f["fileName"] for f in page["files"]]
            if not page.get("nextFileName"):
                return names
            start = {"startFileName": page["nextFileName"]}

    def download(self, bucket: str, name: str, dest: Path) -> None:
        dest.parent.mkdir(parents=True, exist_ok=True)
        url = f"{self.downloads}/file/{bucket}/{quote(name)}"
        for attempt in range(3):
            try:
                with self.http.get(url, stream=True, timeout=120) as resp:
                    resp.raise_for_status()
                    with open(dest, "wb") as out:
                        shutil.copyfileobj(resp.raw, out, 1 << 20)
                return
            except requests.HTTPError as exc:
                # A 403 here is the daily cap. Retrying spends more of it.
                if exc.response.status_code < 500 or attempt == 2:
                    raise
            except requests.ConnectionError:
                if attempt == 2:
                    raise

    def upload(self, bucket: str, name: str, path: Path) -> None:
        target = self._call("b2_get_upload_url", bucketId=self.bucket_id(bucket))
        digest = sha1()
        with open(path, "rb") as src:
            for block in iter(lambda: src.read(1 << 20), b""):
                digest.update(block)
        with open(path, "rb") as src:
            resp = requests.post(
                target["uploadUrl"],
                data=src,
                headers={
                    "Authorization": target["authorizationToken"],
                    "X-Bz-File-Name": quote(name),
                    "Content-Type": "application/gzip",
                    "Content-Length": str(path.stat().st_size),
                    "X-Bz-Content-Sha1": digest.hexdigest(),
                },
                timeout=600,
            )
        resp.raise_for_status()

    def delete(self, name: str, file_id: str) -> None:
        self._call("b2_delete_file_version", fileName=name, fileId=file_id)


def _root() -> Path:
    root = os.environ.get("LAKE_ROOT", "").strip()
    if not root:
        raise SystemExit("LAKE_ROOT is not set.")
    return Path(root)


def _snapshot_bucket() -> str:
    return os.environ["MINIO_BUCKET_BRONZE"]


def latest_snapshot(names: list[str]) -> str | None:
    """Newest snapshot name. Names carry a UTC timestamp, so they sort by age."""
    snapshots = sorted(n for n in names if n.startswith(f"{PREFIX}lake-"))
    return snapshots[-1] if snapshots else None


def stale_versions(versions: list[dict], keep: int = KEEP) -> list[dict]:
    """Every stored version except the newest `keep` uploaded snapshots."""
    uploads = sorted(
        {v["fileName"] for v in versions if v["action"] == "upload"}, reverse=True
    )
    kept = set(uploads[:keep])
    return [v for v in versions if v["fileName"] not in kept]


def log_entries_needed(entries: list[str], checkpoint: int) -> list[str]:
    """The log files that open a table at its latest version.

    The checkpoint holds the state up to its version, so only it and the
    commits after it are needed. -1 means the table was never checkpointed.
    """
    return [
        e
        for e in entries
        if e.startswith(f"{checkpoint:020d}.checkpoint")
        or (e.endswith(".json") and int(e.split(".")[0]) > checkpoint)
    ]


def _tables(root: Path) -> list[Path]:
    return sorted(log.parent for log in root.rglob("_delta_log"))


def pull() -> None:
    root = _root()
    b2 = B2()
    latest = latest_snapshot(b2.names(_snapshot_bucket(), PREFIX))
    if latest is None:
        logger.warning("No snapshot in B2 yet. Building the lake from legacy tables.")
        bootstrap()
        return

    marker = root / MARKER
    if marker.exists() and marker.read_text().strip() == latest:
        logger.info(f"Local lake is {latest}, the newest snapshot. Nothing to fetch.")
        return

    logger.info(f"Fetching {latest}: the local lake is missing or older.")
    with tempfile.TemporaryDirectory() as tmp:
        archive = Path(tmp) / "lake.tar.gz"
        b2.download(_snapshot_bucket(), latest, archive)
        shutil.rmtree(root, ignore_errors=True)
        root.mkdir(parents=True)
        with tarfile.open(archive) as tar:
            tar.extractall(root, filter="data")
    logger.success(f"Restored {len(_tables(root))} tables from {latest}.")


def push() -> None:
    root = _root()
    tables = _tables(root)
    if not tables:
        raise SystemExit(f"No Delta tables under {root}; refusing to upload.")

    # Keeps the archive from growing with every write: files the tables
    # stopped referencing over a week ago, and log entries past retention.
    for path in tables:
        try:
            table = DeltaTable(str(path))
            table.vacuum(retention_hours=168, dry_run=False)
            table.cleanup_metadata()
        except Exception as exc:
            logger.warning(f"Tidying {path} failed (non-fatal): {exc}")

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    name = f"{PREFIX}lake-{stamp}.tar.gz"
    (root / MARKER).write_text(name)

    b2 = B2()
    with tempfile.TemporaryDirectory() as tmp:
        archive = Path(tmp) / "lake.tar.gz"
        with tarfile.open(archive, "w:gz") as tar:
            for item in sorted(root.iterdir()):
                tar.add(item, arcname=item.name)
        size = archive.stat().st_size
        b2.upload(_snapshot_bucket(), name, archive)
    logger.success(f"Uploaded {name}: {len(tables)} tables, {size / 1e6:.1f} MB.")

    try:
        for old in stale_versions(b2.versions(_snapshot_bucket(), PREFIX)):
            b2.delete(old["fileName"], old["fileId"])
            logger.info(f"Deleted old snapshot {old['fileName']}.")
    except requests.RequestException as exc:
        logger.warning(f"Pruning old snapshots failed (non-fatal): {exc}")


def bootstrap() -> None:
    """Copy each legacy table's current state into LAKE_ROOT.

    Only the log needed to open each table and the data files it references
    are fetched, one download apiece: old versions and stale files stay in
    B2. The count is checked against one day's cap before any data file is.
    """
    root = _root()
    b2 = B2()
    if latest_snapshot(b2.names(_snapshot_bucket(), PREFIX)):
        raise SystemExit(
            "Snapshots already exist. A bootstrap would roll the lake back to "
            "the legacy copy, so it is refused. Use pull."
        )

    shutil.rmtree(root, ignore_errors=True)
    plan: list[tuple[str, str, Path]] = []
    for var in BUCKET_VARS:
        bucket = os.environ[var]
        logs: dict[str, list[str]] = {}
        for name in b2.names(bucket, ""):
            if "/_delta_log/" in name and not name.startswith(PREFIX):
                table, _, entry = name.partition("/_delta_log/")
                logs.setdefault(table, []).append(entry)

        for table, entries in sorted(logs.items()):
            local = root / bucket / table
            log = local / "_delta_log"
            checkpoint = -1
            if "_last_checkpoint" in entries:
                b2.download(
                    bucket,
                    f"{table}/_delta_log/_last_checkpoint",
                    log / "_last_checkpoint",
                )
                last = json.loads((log / "_last_checkpoint").read_text())
                checkpoint = int(last["version"])
            for entry in log_entries_needed(entries, checkpoint):
                b2.download(bucket, f"{table}/_delta_log/{entry}", log / entry)

            files = DeltaTable(str(local)).files()
            plan += [(bucket, f"{table}/{f}", local / f) for f in files]
            logger.info(f"{bucket}/{table}: version log fetched, {len(files)} files.")

    if len(plan) > BOOTSTRAP_BUDGET:
        raise SystemExit(
            f"{len(plan)} data files exceed the {BOOTSTRAP_BUDGET} download budget."
        )

    logger.info(f"Downloading {len(plan)} data files.")
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda job: b2.download(*job), plan))

    for path in _tables(root):
        rows = DeltaTable(str(path)).to_pyarrow_table().num_rows
        logger.info(f"{path.relative_to(root).as_posix()}: {rows:,} rows.")
    logger.success(f"Bootstrapped {len(_tables(root))} tables into {root}.")


if __name__ == "__main__":
    commands = {"pull": pull, "push": push, "bootstrap": bootstrap}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        raise SystemExit(f"usage: python -m data.snapshot {{{'|'.join(commands)}}}")
    commands[sys.argv[1]]()
