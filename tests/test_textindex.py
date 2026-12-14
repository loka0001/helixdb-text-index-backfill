import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from textindex import compare, ulps  # noqa: E402


def test_ulps():
    assert ulps(1.0, 1.0) == 0
    assert ulps(1.0, 1.0000001) == 1
    assert ulps(-0.0, 0.0) == 0


def test_compare_detects_order_and_score_changes():
    a = [{"q": "x", "hits": [[1, 2.0], [2, 1.0]]}]
    swapped = [{"q": "x", "hits": [[2, 1.0], [1, 2.0]]}]
    nudged = [{"q": "x", "hits": [[1, 2.0000002], [2, 1.0]]}]
    assert compare(a, a)["identical"] == 1
    assert compare(a, swapped) == dict(
        queries=1, same_id_set=1, identical=0, max_score_ulp=0, differing=["x"]
    )
    assert compare(a, nudged)["max_score_ulp"] == 1


def test_small_runs_agree(tmp_path):
    corpus = tmp_path / "c.jsonl"
    words = "index database query bulk load passage graph vector search engine".split()
    with corpus.open("w") as f:
        for i in range(600):
            text = " ".join(words[(i * 7 + j) % len(words)] for j in range(12 + i % 9))
            f.write(json.dumps({"id": i, "text": text}) + "\n")
    out = {}
    for mode in ("backfill", "online"):
        dest = tmp_path / f"{mode}.json"
        subprocess.run(
            [
                sys.executable,
                str(ROOT / "textindex.py"),
                "--corpus",
                str(corpus),
                "--n",
                "600",
                "--mode",
                mode,
                "--batch",
                "200",
                "--queries",
                "12",
                "--settle",
                "0.5",
                "--out",
                str(dest),
            ],
            check=True,
            cwd=ROOT,
        )
        out[mode] = json.loads(dest.read_text())
    assert out["backfill"]["index"]["status"] == "succeeded"
    for run in out.values():
        n = len(run["queries"])
        assert n >= 6 and sum(bool(q["hits"]) for q in run["queries"]) >= n // 2
        assert compare(run["queries"], run["after_restart"])["identical"] == n
    pair = compare(out["backfill"]["queries"], out["online"]["queries"])
    assert pair["identical"] == pair["queries"]
