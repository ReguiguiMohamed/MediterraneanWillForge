# ADR-002: A Local Lake, Backed Up to B2 as Snapshots

**Status:** Accepted
**Date:** 2026-12-07

## Context

The hosted pipeline read and wrote its Delta tables directly on Backblaze B2.
The account caps downloads (Class B calls) at 2,500 a day, and the cap cannot
be raised on this account. Uploads (Class A) are unlimited.

A Delta read pays one download per object it touches: the checkpoint, the
commits after it, and at least one data file per partition. A census of the
three buckets on 2026-12-07 found 7,993 objects and 376 MB, most of it
checkpoints and data files that no version still references, because nothing
ever vacuumed. An ordinary day stayed under the cap, but anything else hit it:

- 2026-08-18 and 2026-08-25: backfills and a repair run, then the report failed.
- 2026-12-07: a weather rebuild used the whole day, and the report built after
  it failed on its first read.

Each fix so far shaved reads: checkpoints, one log open per source, a Gold
window. None changed the fact that cost grows with history and with every extra
run in a day.

## Options

| Option | Why not, or why |
|---|---|
| Raise the cap | Not available on this account. |
| Shave reads further, partition Silver by month | Buys time again. A rebuild still reads every file once. |
| Move the lake to Cloudflare R2 (10M reads a month free) | A new account, a checkout flow and a migration, for a lake that is still read over the network on every run. |
| Publish the lake as a GitHub release | The repository is public, and WAQI's terms forbid redistributing its data as an archive. |
| **Work on a local lake, keep it in the CI cache, back it up to B2** | B2 is only written to, which is free and unlimited. Chosen. |

## Decision

The pipeline works on a Delta lake on the runner's disk, at `LAKE_ROOT`.
`data.storage.table_uri()` turns `bucket/table` into a local path when
`LAKE_ROOT` is set and into `s3://bucket/table` when it is not, so local
development, CI and SQLMesh on MinIO are unchanged.

Each pipeline run:

1. restores the newest lake from the GitHub Actions cache,
2. lists B2's snapshots and downloads the newest only if the cache is missing
   or older (`python -m data.snapshot pull`),
3. runs every stage on local disk,
4. vacuums the tables, uploads the lake as one `tar.gz` to
   `<bronze bucket>/_lake/`, and keeps the newest seven
   (`python -m data.snapshot push`),
5. saves the lake to the cache.

A file in the lake names the snapshot it matches, which is how step 2 knows a
cache is current. The report workflow restores the same cache and runs step 2.

While B2 holds no snapshot, `pull` builds the first one from the legacy tables
instead (`python -m data.snapshot bootstrap`). It downloads only each table's
latest checkpoint, the commits after it and the data files that version
references, and it is refused once any snapshot exists.

## Consequences

- A normal day downloads nothing from B2. A cache miss costs one download.
  Each run makes a handful of listing calls (Class C) and one upload.
- Backfills and rebuilds run on local disk, so they cost no B2 reads at all.
- Runs are serialised by a `lake` concurrency group, since two runs on the same
  lake would each upload their own copy and the later one would win.
- A run that fails part way still uploads what it wrote, as it did when the
  lake lived in B2. Delta commits are atomic on local disk.
- Time travel is bounded by the seven-day vacuum and the seven snapshots.
- The tables under the bucket roots stopped changing on 2026-12-07. Nothing
  reads them any more, and they can be deleted to free B2 storage. Deleting
  them also retires the bootstrap: if every snapshot were ever lost, it would
  otherwise rebuild the lake as of that date.
- To work on the real data locally, set `LAKE_ROOT=data/lake` and run
  `python -m data.snapshot pull`.

## Rollback

Remove `LAKE_ROOT` and the snapshot steps from the workflows. The code then
reads B2 directly again. To carry the newer data back, extract the newest
snapshot and upload its bucket folders to the buckets.
