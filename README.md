# Text index after a bulk load in embedded HelixDB

[![ci](https://github.com/loka0001/helixdb-text-index-backfill/actions/workflows/ci.yml/badge.svg)](https://github.com/loka0001/helixdb-text-index-backfill/actions/workflows/ci.yml)

If you bulk-load a graph and then add full-text search, how long until it is searchable, where does the time go, and are the results the same as indexing first? Measured here on an embedded build. An independent study, not affiliated with HelixDB.

Measurements for [HelixDB#1400](https://github.com/HelixDB/helix-db/issues/1400): per-stage timings and bytes read for a text-index backfill, a comparison with building the index before the load, and an exact parity check of the results.

`helix-db` 0.5.0 and `helix-db-embedded` 0.4.0 from PyPI. Real text from the Django 5.1.4 and CPython 3.13.1 documentation, up to 20,000 passages (4.3 MiB). Three rounds per setting in shuffled order, each in a fresh process and database. 4-core Xeon at 2.1 GHz, Linux, Python 3.12.

## Results

**Time until the passages are searchable** (median of 3):

| Passages | Load, then index | Index, then load | Index first, queries settled |
|---:|---:|---:|---:|
| 5,000 | 1.42 s | 0.36 s | 0.36 s |
| 10,000 | 3.38 s | 0.72 s | 0.72 s |
| 20,000 | 9.72 s | 1.46 s | 2.46 s |

Backfill time grows faster than the data. From 10,000 to 20,000 passages the input doubles and the index build takes 3.1 times as long.

**Backfill stages**, timed from the stage changes reported by `get_index_operation`:

| Stage | 5,000 | 10,000 | 20,000 | 10k → 20k |
|---|---:|---:|---:|---:|
| scan | 0.62 s | 1.50 s | 3.41 s | ×2.3 |
| scan_partitions | 0.31 s | 0.77 s | 2.42 s | ×3.1 |
| compact | 0.10 s | 0.21 s | 1.56 s | ×7.6 |
| validate_manifests | 0.10 s | 0.26 s | 1.03 s | ×4.0 |
| **index build** | **1.13 s** | **2.73 s** | **8.48 s** | **×3.1** |

| | 5,000 | 10,000 | 20,000 |
|---|---:|---:|---:|
| Passage text | 0.93 MiB | 2.01 MiB | 4.31 MiB |
| Source bytes read (engine counter) | 22.8 MiB | 48.1 MiB | 100.7 MiB |
| Read per byte of text | 24.6× | 24.0× | 23.4× |
| Bytes written | 17.6 MiB | 37.0 MiB | 76.8 MiB |
| Output operations | 151,478 | 318,660 | 658,676 |

Reads grow linearly, at about 24 bytes per byte of text. The growth that outpaces the data is in `compact` and `validate_manifests`, with `scan_partitions` next.

**Building the index first has a cost after the load:**

| 20,000 passages | Load, then index | Index, then load |
|---|---:|---:|
| Query p50 right after load | 2.3 ms | 23.9 ms |
| Query p50 after settling | 1.9 ms | 3.8 ms |
| Query p50 after reopening | 3.6 ms | 5.1 ms |
| Peak process memory | 207 MiB | 372 MiB |
| Files on disk | 46.0 MiB | 51.6 MiB |

Queries against an index built during the load start 10 times slower and recover within about a second as background work finishes. They then stay about twice as slow as a backfilled index, and the process needs 80% more memory during the load.

**Result parity.** 100 queries per run (rare, mid-frequency and common terms, plus pairs), top 10 with raw `$score`. All 54 checks gave identical ids, identical order and bit-identical scores (0 ULP):

- each run against the first run at the same size, across both build orders and all rounds;
- each run before and after background work settled;
- each run before and after closing and reopening the database.

The issue notes a one-ULP score change and two swapped positions between build orders on v0.0.19, untested on newer versions. On this embedded build the two orders agree exactly.

## What this suggests

1. The super-linear part of a quiescent backfill is in `compact` and `validate_manifests`. Those are the places a bounded, generation-scoped path would pay off most, more than the scan itself.
2. The scan reads about 24 bytes per byte of indexed text, and that ratio holds as the input grows. Measuring how much of that is the property column versus the rest of the node record would show whether a column-only source path could cut it.
3. For users today, building the text index before a bulk load gives searchable data 4 times sooner at 20,000 passages. The cost is slower queries until the next compaction and higher peak memory. That trade-off may be worth a sentence in the docs.

## Method

- `corpus.py` builds the passages: paragraphs of 12 to 200 words from the Django 5.1.4 archive on PyPI (checked by SHA-256) and the CPython docs at tag v3.13.1 (checked by commit). It produces 20,053 passages and the study uses the first 20,000.
- `textindex.py` runs one trial in a fresh database. Writes go in batches of 1,000 passages. The index status is polled every 50 ms, and each stage change is timestamped with the progress counters. Polling every 2, 50 or 250 ms gave the same build time (8.6, 8.9 and 8.6 s at 20,000), so polling does not slow the build.
- "Settled" is the first moment the median of 10 probe queries comes within 25% of its value after 12 seconds.
- `study.py` runs 3 sizes × 2 orders × 3 rounds in shuffled order (seed 1400) and writes `results/textindex.json` with every raw run, the stage timelines and all hits.
- Telemetry is turned off through `DO_NOT_TRACK` and `HELIX_TELEMETRY_LEVEL=off`.

These are client-side timings of an embedded build on one machine. They do not separate CPU from I/O wait, and they say nothing about the standalone server or partitioned indexes.

## Run it

```bash
python3.12 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python corpus.py --n 20000          # downloads the Django archive and a sparse CPython checkout
python study.py                     # about 6 minutes on 4 cores
pytest tests                        # parity helpers and a small end-to-end run
```

One trial on its own:

```bash
python textindex.py --n 20000 --mode backfill
python textindex.py --n 20000 --mode online
```

## Also here: resuming a bulk load after a crash

`loader/` holds a single-writer loader that commits a marker node in the same write as each batch, so the marker count tells a restarted process exactly where to continue. `loader/crash_test.py` kills the process right after batch 1, 5 or 9 of 10, for two graph shapes. Every restart kept exactly the acknowledged prefix, passed a full audit of every root, and a replay wrote nothing twice. `results/loader.json` has a batch-size study from the same loader: 1,000 records per write was about twice as fast as 100, and extra payload threads made no difference.

![crash_test.py: after each kill, the restart keeps exactly the acknowledged batches and a replay writes nothing twice](docs/screenshot.png)

## Tests and CI

CI runs `pytest tests` (parity helpers and a small end-to-end run) and `loader/crash_test.py` on every push. The timings above are not re-measured in CI.

## License

[MIT](LICENSE) for this code. The corpus is downloaded from Django and CPython, which keep their own licenses.
