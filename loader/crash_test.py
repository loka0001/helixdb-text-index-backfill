"""Kill the loader after batch 1, 5 or 9 of 10, restart it, and check the result.

For each graph shape and cut point: the first process exits with code 75 right
after the cut batch is acknowledged; a second process resumes and audits every
root; a third run must find nothing left to write.
"""

import itertools
import json
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).parent


def load(root, width, *extra, expect=0):
    cmd = [
        sys.executable,
        str(HERE / "restart.py"),
        "--n",
        "10000",
        "--batch",
        "1000",
        "--workers",
        "2",
        "--width",
        str(width),
        "--root",
        root,
        *extra,
    ]
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    if p.returncode != expect:
        raise RuntimeError((cmd, p.returncode, p.stderr[-2000:]))
    return json.loads(p.stdout) if expect == 0 else None


def main():
    rows = []
    for width, cut in itertools.product([2, 5], [1, 5, 9]):
        with tempfile.TemporaryDirectory() as tmp:
            load(tmp, width, "--crash-at", str(cut), expect=75)
            resumed = load(tmp, width, "--verify")
            replay = load(tmp, width)
            row = dict(
                width=width,
                killed_after=cut * 1000,
                kept=resumed["skipped"],
                nodes=resumed["nodes"],
                edges=resumed["edges"],
                roots_audited=resumed["audited_roots"],
                replay_skipped=replay["skipped"],
            )
            ok = row["kept"] == row["killed_after"] and replay["skipped"] == 10000
            print(json.dumps(row), "ok" if ok else "MISMATCH", flush=True)
            rows.append(row)
    Path("results").mkdir(exist_ok=True)
    Path("results/crash_test.json").write_text(json.dumps(rows, indent=1))


if __name__ == "__main__":
    main()
