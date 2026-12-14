"""Single-writer bulk loader for embedded HelixDB that can resume after a crash.

Each batch is written together with a Marker node in the same write, so the
number of Marker nodes is the number of committed batches. On start the loader
counts them and skips that prefix. --crash-at N exits the process right after
batch N is acknowledged, without closing the database, to test that path.
Graphs are synthetic: pairs (one edge) or stars with four leaves.
"""

import os

os.environ.setdefault("DO_NOT_TRACK", "1")
os.environ.setdefault("HELIX_TELEMETRY_LEVEL", "off")

import argparse
import json
import math
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import perf_counter as clock

import psutil
from helixdb import (
    Client,
    Disk,
    ParamRef,
    define_params,
    g,
    param,
    read_batch,
    write_batch,
)


def template(width):
    fields = {f"p{i}": param.i64() for i in range(width)}
    schema = define_params({"rows": param.array(param.object(fields))})
    body = write_batch()
    for name, field in fields.items():
        body = body.var_as(name, g().add_n("Item", {"external_id": ParamRef(name, field)}))
        if name != "p0":
            body = body.var_as("edge" + name, g().n("p0").add_e("Link", name))
    batch = (
        write_batch()
        .for_each_param("rows", body)
        .var_as("checkpoint", g().add_n("Marker", {}))
        .returning(["checkpoint"])
    )
    return schema, batch


def fetch(c, traversal):
    return c.query(read_batch().var_as("q", traversal).returning(["q"]).to_query_request())["q"]


def audit(c, n, width):
    nodes = fetch(c, g().n_with_label("Item").value_map(None))
    by_key = {r["external_id"]: r["$id"] for r in nodes}
    if len(nodes) != n or set(by_key) != set(range(n)):
        raise RuntimeError("external ID mismatch")
    roots = list(range(0, n, width))
    sample = roots if n <= 10000 else [roots[k * (len(roots) - 1) // 100] for k in range(101)]
    for key in sample:
        dest = fetch(c, g().n(by_key[key]).out("Link").value_map(["external_id"]))
        if sorted(r["external_id"] for r in dest) != list(range(key + 1, key + width)):
            raise RuntimeError(f"fan-out mismatch at {key}")
    return len(sample)


def count(c):
    return c.query(
        read_batch()
        .var_as("done", g().n_with_label("Marker").count())
        .var_as("nodes", g().n_with_label("Item").count())
        .var_as("edges", g().e_with_label("Link").count())
        .returning(["done", "nodes", "edges"])
        .to_query_request()
    )


def run(root, n, size, workers, interrupt=True, width=2, crash_at=None, verify=False):
    if min(size, n, workers) < 1 or width not in (2, 5) or n % width or size % width:
        raise ValueError("record and batch sizes must be positive multiples of width")
    root = Path(root).resolve()
    root.mkdir(exist_ok=True, parents=True)
    manifest = root / "config.json"
    cfg = [n, size, "pairs-v1" if width == 2 else "stars-v2"]
    schema, batch = template(width)
    if manifest.exists():
        if json.loads(manifest.read_text()) != cfg:
            raise ValueError("incompatible checkpoint")
    elif any(root.iterdir()):
        raise ValueError("expected a dedicated empty directory")
    else:
        manifest.write_text(json.dumps(cfg))
    peak = [0]
    stop = threading.Event()

    def sample():
        proc = psutil.Process()
        while not stop.is_set():
            peak[0] = max(peak[0], proc.memory_info().rss)
            stop.wait(0.02)

    thread = threading.Thread(target=sample, daemon=True)
    thread.start()

    def connect():
        return Client.embedded(Disk(str(root), "pairs"))

    total = math.ceil(n / size)

    def progress(c):
        x = count(c)
        k = x["done"]
        if (
            k > total
            or x["nodes"] != min(n, k * size)
            or x["edges"] * width != x["nodes"] * (width - 1)
        ):
            raise RuntimeError(x)
        return k

    def prepare(k):
        rows = [
            {f"p{j}": i + j for j in range(width)}
            for i in range(k * size, min(n, (k + 1) * size), width)
        ]
        return batch.to_query_request(schema, {"rows": rows}), len(
            json.dumps(rows, separators=(",", ":")).encode()
        )

    c = connect()
    try:
        start = progress(c)
        recovery = None
        raw = 0
        times = []
        t = clock()
        with ThreadPoolExecutor(workers) as pool:
            for lo in range(start, total, workers * 2):
                for offset, (request, length) in enumerate(
                    pool.map(prepare, range(lo, min(total, lo + workers * 2)))
                ):
                    c.query(request)
                    raw += length
                    k = lo + offset + 1
                    if crash_at == k:
                        os._exit(75)
                    if interrupt and k == total // 2:
                        c.close()
                        r = clock()
                        c = connect()
                        if progress(c) != k:
                            raise RuntimeError("resume mismatch")
                        recovery = clock() - r
        elapsed = clock() - t
        if progress(c) != total:
            raise RuntimeError("incomplete")
        for _ in range(41):
            q = (
                read_batch()
                .var_as(
                    "q",
                    g().n_with_label("Item").limit(1).out("Link").value_map(["external_id"]),
                )
                .returning(["q"])
                .to_query_request()
            )
            a = clock()
            ans = c.query(q)
            times.append(1000 * (clock() - a))
            if not ans["q"]:
                raise RuntimeError("empty traversal")
        counts = count(c)
        audited = audit(c, n, width) if verify else None
    finally:
        c.close()
        stop.set()
        thread.join()
    disk = sum(p.stat().st_size for p in root.rglob("*") if p.is_file() and p != manifest)
    added = n - min(n, start * size)
    return dict(
        engine="HelixDB embedded",
        n=n,
        batch=size,
        workers=workers,
        skipped=n - added,
        seconds=elapsed,
        records_s=added / elapsed,
        relationships_s=added * (width - 1) / width / elapsed,
        width=width,
        audited_roots=audited,
        peak_mib=peak[0] / 2**20,
        disk_bytes=disk,
        amplification=disk / raw if raw and start == 0 else None,
        recovery_s=recovery,
        p95_ms=sorted(times)[38],
        **counts,
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--n", type=int, default=10000)
    p.add_argument("--batch", type=int, default=1000)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--root")
    p.add_argument("--output")
    p.add_argument("--width", type=int, choices=[2, 5], default=2)
    p.add_argument("--crash-at", type=int)
    p.add_argument("--verify", action="store_true")
    a = p.parse_args()
    if a.crash_at and (not a.root or a.crash_at < 1 or a.crash_at > math.ceil(a.n / a.batch)):
        p.error("crash injection requires a persistent root and a valid batch number")
    with tempfile.TemporaryDirectory() as tmp:
        result = run(
            a.root or tmp,
            a.n,
            a.batch,
            a.workers,
            width=a.width,
            crash_at=a.crash_at,
            verify=a.verify,
        )
    print(json.dumps(result))
    if a.output:
        Path(a.output).write_text(json.dumps(result, indent=2))
