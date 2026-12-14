"""Run the text-index study: sizes x build order x rounds, each in a fresh process."""

import argparse
import itertools
import json
import platform
import random
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

from textindex import compare


def one(n, mode, corpus):
    with tempfile.NamedTemporaryFile(suffix=".json") as f:
        subprocess.run(
            [
                sys.executable,
                "textindex.py",
                "--n",
                str(n),
                "--mode",
                mode,
                "--corpus",
                str(corpus),
                "--out",
                f.name,
            ],
            check=True,
            timeout=900,
        )
        return json.loads(Path(f.name).read_text())


def stage_seconds(run):
    totals = {}
    for s in run["index"]["stages"]:
        totals[s["stage"]] = totals.get(s["stage"], 0.0) + s["seconds"]
    return totals


def summarize(runs):
    out = []
    for (n, mode), group in itertools.groupby(
        sorted(runs, key=lambda r: (r["n"], r["mode"])), key=lambda r: (r["n"], r["mode"])
    ):
        group = list(group)

        def med(key, group=group):
            return statistics.median(r[key] for r in group)

        row = dict(
            n=n,
            mode=mode,
            rounds=len(group),
            load_s=med("load_s"),
            searchable_s=med("searchable_s"),
            searchable_min=min(r["searchable_s"] for r in group),
            searchable_max=max(r["searchable_s"] for r in group),
            peak_mib=med("peak_mib"),
            disk_mib=med("disk_bytes") / 2**20,
            input_mib=group[0]["input_bytes"] / 2**20,
            first_query_p50_ms=statistics.median(
                q["ms"] for r in group for q in r["first_queries"]
            ),
            settled_query_p50_ms=statistics.median(q["ms"] for r in group for q in r["queries"]),
            settled_after_s=med("settled_after_s"),
            fast_search_s=statistics.median(
                r["searchable_s"] + r["settled_after_s"] for r in group
            ),
        )
        if mode == "backfill":
            row["index_s"] = statistics.median(r["index"]["seconds"] for r in group)
            stages = [stage_seconds(r) for r in group]
            row["stages_s"] = {
                k: statistics.median(s.get(k, 0.0) for s in stages) for k in stages[0]
            }
            prog = group[0]["index"]["final"]["progress"]
            row["source_read_mib"] = int(prog["input_bytes"]) / 2**20
            row["written_mib"] = int(prog["output_bytes"]) / 2**20
            row["output_operations"] = int(prog["output_operations"])
            row["read_amplification"] = int(prog["input_bytes"]) / group[0]["input_bytes"]
            row["poll_overhead_s"] = statistics.median(r["index"]["poll_seconds"] for r in group)
        out.append(row)
    return out


def parity(runs):
    checks = []
    for n in sorted({r["n"] for r in runs}):
        group = [r for r in runs if r["n"] == n]
        ref = group[0]["queries"]
        for r in group:
            checks.append(
                dict(n=n, mode=r["mode"], against="first run", **compare(ref, r["queries"]))
            )
            checks.append(
                dict(
                    n=n,
                    mode=r["mode"],
                    against="before settling",
                    **compare(r["first_queries"], r["queries"]),
                )
            )
            checks.append(
                dict(
                    n=n,
                    mode=r["mode"],
                    against="after restart",
                    **compare(r["queries"], r["after_restart"]),
                )
            )
    return checks


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--sizes", default="5000,10000,20000")
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--corpus", type=Path, default=Path("data/passages.jsonl"))
    p.add_argument("--out", type=Path, default=Path("results/textindex.json"))
    a = p.parse_args()
    sizes = [int(x) for x in a.sizes.split(",")]
    plan = [(n, m) for n in sizes for m in ("backfill", "online")]
    rng = random.Random(1400)
    runs = []
    for r in range(a.rounds):
        rng.shuffle(plan)
        for n, mode in plan:
            res = one(n, mode, a.corpus)
            res["round"] = r + 1
            runs.append(res)
            print(r + 1, n, mode, round(res["searchable_s"], 3), flush=True)
    import helixdb  # noqa: E402  only for the version string
    from importlib.metadata import version

    report = dict(
        host=platform.platform(),
        python=platform.python_version(),
        helix_db=version("helix-db"),
        helix_db_embedded=version("helix-db-embedded"),
        sdk_module=helixdb.__name__,
        summary=summarize(runs),
        parity=parity(runs),
        runs=runs,
    )
    a.out.parent.mkdir(exist_ok=True)
    a.out.write_text(json.dumps(report, indent=1))
    for row in report["summary"]:
        print(json.dumps({k: (round(v, 3) if isinstance(v, float) else v) for k, v in row.items()}))
    bad = [c for c in report["parity"] if c["identical"] != c["queries"]]
    print("parity: all identical" if not bad else f"parity differences: {bad}")


if __name__ == "__main__":
    main()
