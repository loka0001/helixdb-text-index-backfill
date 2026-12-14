"""Text index after a bulk load: build order, stage timings and result parity.

One run = one fresh embedded database in its own process.

  backfill  load every passage, then create the text index and wait for it
  online    create the text index on the empty label, then load

While a backfill runs, the index operation status is polled and every change of
stage is timestamped, together with the progress counters the engine reports
(entities, input bytes, output bytes, output operations).

Once the data is searchable, the fixed query set runs immediately, then a small
probe set is timed every half second while background work settles, then the
full set runs again. Finally the database is closed and reopened and the set
runs a third time. Hits keep their ids, order and raw float scores so every
pass and every run can be compared exactly.
"""

import argparse
import json
import os
import struct
import tempfile
import threading
import time
from pathlib import Path

os.environ.setdefault("DO_NOT_TRACK", "1")
os.environ.setdefault("HELIX_TELEMETRY_LEVEL", "off")

import psutil  # noqa: E402
from helixdb import (  # noqa: E402
    Client,
    Disk,
    ParamRef,
    Projection,
    define_params,
    g,
    param,
    read_batch,
    write_batch,
)

LABEL, FIELD = "Passage", "body"
DONE = {"succeeded", "failed", "aborted"}


def load_passages(path, n):
    rows = []
    with open(path) as f:
        for line in f:
            rows.append(json.loads(line))
            if len(rows) == n:
                break
    if len(rows) < n:
        raise SystemExit(f"corpus has only {len(rows)} passages")
    return rows


def writer():
    schema = define_params(
        {"rows": param.array(param.object({"k": param.i64(), "b": param.string()}))}
    )
    body = write_batch().var_as(
        "p",
        g().add_n(LABEL, {"k": ParamRef("k", param.i64()), FIELD: ParamRef("b", param.string())}),
    )
    return schema, write_batch().for_each_param("rows", body).returning([])


def create_index(c):
    req = write_batch().var_as("ix", g().create_text_index_nodes(LABEL, FIELD)).returning(["ix"])
    return c.query(req.to_query_request())["ix"]


def wait(c, operation_id, interval):
    """Poll an index operation; return its stage timeline and final status."""
    req = (
        read_batch()
        .var_as("s", g().get_index_operation(operation_id))
        .returning(["s"])
        .to_query_request()
    )
    start = time.perf_counter()
    timeline, last, polls, poll_s = [], None, 0, 0.0
    while True:
        a = time.perf_counter()
        status = c.query(req)["s"]
        poll_s += time.perf_counter() - a
        polls += 1
        key = (status.get("stage"), status.get("status"))
        if key != last:
            timeline.append(
                dict(
                    t=time.perf_counter() - start,
                    stage=key[0],
                    status=key[1],
                    progress=status.get("progress"),
                )
            )
            last = key
        if status.get("status") in DONE:
            break
        time.sleep(interval)
    stages = []
    for cur, nxt in zip(timeline, timeline[1:], strict=False):
        stages.append(dict(stage=cur["stage"], seconds=nxt["t"] - cur["t"]))
    return dict(
        seconds=time.perf_counter() - start,
        status=status.get("status"),
        stages=stages,
        timeline=timeline,
        final=status,
        polls=polls,
        poll_seconds=poll_s,
    )


def queries(rows, count, seed_terms):
    """Deterministic query set: rare, mid-frequency and common terms plus pairs."""
    df = {}
    for r in rows:
        for w in set(r["text"].lower().split()):
            w = w.strip(".,;:()[]\"'")
            if w.isalpha() and len(w) > 3:
                df[w] = df.get(w, 0) + 1
    ranked = sorted(df, key=lambda w: (-df[w], w))
    n = len(ranked)
    picks = []
    for band in (ranked[: n // 100], ranked[n // 100 : n // 10], ranked[n // 10 : n // 2]):
        step = max(1, len(band) // (count // 4))
        picks += band[::step][: count // 4]
    pairs = [f"{a} {b}" for a, b in zip(picks[::2], picks[1::2], strict=False)][
        : count - len(picks)
    ]
    return (seed_terms + picks + pairs)[:count]


def search(c, terms, k):
    out = []
    for term in terms:
        req = (
            read_batch()
            .var_as(
                "h",
                g()
                .text_search_nodes(LABEL, FIELD, term, k, None)
                .project([Projection.property("k", "k"), Projection.property("$score", "score")]),
            )
            .returning(["h"])
            .to_query_request()
        )
        a = time.perf_counter()
        hits = c.query(req)["h"]
        ms = 1000 * (time.perf_counter() - a)
        out.append(dict(q=term, ms=ms, hits=[[h["k"], h["score"]] for h in hits]))
    return out


def settle(c, terms, k, seconds, step=0.5):
    """Median probe latency every `step` seconds while background work settles."""
    curve, start = [], time.perf_counter()
    while True:
        t = time.perf_counter() - start
        ms = sorted(q["ms"] for q in search(c, terms, k))
        curve.append(dict(t=t, p50_ms=ms[len(ms) // 2]))
        if t >= seconds:
            return curve
        time.sleep(max(0.0, step - (time.perf_counter() - start - t)))


def settled_after(curve, tolerance=1.25):
    """First time the probe median is within `tolerance` of the final median."""
    final = curve[-1]["p50_ms"]
    for point in curve:
        if point["p50_ms"] <= tolerance * final:
            return point["t"]
    return curve[-1]["t"]


def run(corpus, n, mode, batch, k, nq, interval, settle_s):
    rows = load_passages(corpus, n)
    terms = queries(rows, nq, ["database", "migration", "asynchronous"])
    schema, write = writer()
    peak = [0]
    stop = threading.Event()

    def sample():
        proc = psutil.Process()
        while not stop.is_set():
            peak[0] = max(peak[0], proc.memory_info().rss)
            stop.wait(0.01)

    threading.Thread(target=sample, daemon=True).start()
    result = dict(mode=mode, n=n, batch=batch, k=k)
    with tempfile.TemporaryDirectory() as tmp:
        c = Client.embedded(Disk(tmp, "corpus"))
        t0 = time.perf_counter()
        if mode == "online":
            receipt = create_index(c)
            result["empty_index"] = wait(c, receipt["operation_id"], interval)
        a = time.perf_counter()
        for s in range(0, n, batch):
            chunk = [{"k": r["id"], "b": r["text"]} for r in rows[s : s + batch]]
            c.query(write.to_query_request(schema, {"rows": chunk}))
        result["load_s"] = time.perf_counter() - a
        if mode == "backfill":
            receipt = create_index(c)
            result["index"] = wait(c, receipt["operation_id"], interval)
        result["searchable_s"] = time.perf_counter() - t0
        result["first_queries"] = search(c, terms, k)
        result["settle"] = settle(c, terms[:10], k, settle_s)
        result["settled_after_s"] = settled_after(result["settle"])
        result["queries"] = search(c, terms, k)
        c.close()
        a = time.perf_counter()
        c = Client.embedded(Disk(tmp, "corpus"))
        result["reopen_s"] = time.perf_counter() - a
        result["after_restart"] = search(c, terms, k)
        c.close()
        result["disk_bytes"] = sum(p.stat().st_size for p in Path(tmp).rglob("*") if p.is_file())
    stop.set()
    result["peak_mib"] = peak[0] / 2**20
    result["input_bytes"] = sum(len(r["text"].encode()) for r in rows)
    return result


def ulps(a, b):
    """Distance between two scores in float32 units in the last place."""

    def key(x):
        i = struct.unpack("<i", struct.pack("<f", x))[0]
        return i if i >= 0 else -(i & 0x7FFFFFFF)

    return abs(key(a) - key(b))


def compare(a, b):
    """Exact comparison of two query result lists."""
    same_ids = same_order_scores = 0
    max_ulp, diffs = 0, []
    for x, y in zip(a, b, strict=True):
        ids_x, ids_y = [h[0] for h in x["hits"]], [h[0] for h in y["hits"]]
        if sorted(ids_x) == sorted(ids_y):
            same_ids += 1
        if x["hits"] == y["hits"]:
            same_order_scores += 1
        else:
            diffs.append(x["q"])
        for (i1, s1), (i2, s2) in zip(x["hits"], y["hits"], strict=False):
            if i1 == i2:
                max_ulp = max(max_ulp, ulps(s1, s2))
    return dict(
        queries=len(a),
        same_id_set=same_ids,
        identical=same_order_scores,
        max_score_ulp=max_ulp,
        differing=diffs[:10],
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--corpus", type=Path, default=Path("data/passages.jsonl"))
    p.add_argument("--n", type=int, default=20000)
    p.add_argument("--mode", choices=["backfill", "online"], required=True)
    p.add_argument("--batch", type=int, default=1000)
    p.add_argument("--k", type=int, default=10)
    p.add_argument("--queries", type=int, default=100)
    p.add_argument("--poll", type=float, default=0.05, help="status poll interval, seconds")
    p.add_argument("--settle", type=float, default=12.0, help="seconds to watch query latency")
    p.add_argument("--out", type=Path)
    a = p.parse_args()
    out = run(a.corpus, a.n, a.mode, a.batch, a.k, a.queries, a.poll, a.settle)
    text = json.dumps(out)
    if a.out:
        a.out.write_text(text)
    else:
        print(text)
