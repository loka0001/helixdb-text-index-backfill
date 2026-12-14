"""Build a reproducible passage corpus from real technical documentation.

Two pinned sources: the Django 5.1.4 source archive from PyPI (checked by
SHA-256) and the CPython documentation at tag v3.13.1 (checked by commit).
Paragraphs are cleaned of reStructuredText markup and kept between 12 and 200
words. The output is deterministic for the same sources.
"""

import argparse
import hashlib
import io
import json
import re
import subprocess
import tarfile
import urllib.request
from pathlib import Path

URL = (
    "https://files.pythonhosted.org/packages/d3/e8/"
    "536555596dbb79f6e77418aeb40bdc1758c26725aba31919ba449e6d5e6a/Django-5.1.4.tar.gz"
)
SHA256 = "de450c09e91879fa5a307f696e57c851955c910a438a35e6b4c895e86bedc82a"
CPYTHON = "https://github.com/python/cpython.git"
CPYTHON_TAG = "v3.13.1"
CPYTHON_COMMIT = "067145177975eadd61a0c907d0d177f7b6a5a3de"

ROLE = re.compile(r":[a-z:]+:`~?([^`<]*?)(?:\s*<[^>]*>)?`")
LINK = re.compile(r"`([^`<]+?)\s*<[^>]*>`_+")
MARK = re.compile(r"``|\*\*|`|_\b")


def clean(text):
    text = ROLE.sub(r"\1", text)
    text = LINK.sub(r"\1", text)
    text = MARK.sub("", text)
    return " ".join(text.split())


def split(raw):
    for block in raw.split("\n\n"):
        lines = block.strip("\n").splitlines()
        if not lines or lines[0].startswith((" ", "..", "=", "-", "*", "#", ">>>", "|")):
            continue
        text = clean(" ".join(lines))
        if 12 <= len(text.split()) <= 200:
            yield text


def django_docs(data):
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        members = sorted(
            (m for m in tar if m.isfile() and "/docs/" in m.name and m.name.endswith(".txt")),
            key=lambda m: m.name,
        )
        for m in members:
            yield from split(tar.extractfile(m).read().decode("utf-8", "replace"))


def cpython_docs(root):
    if not root.exists():
        subprocess.run(
            [
                "git",
                "clone",
                "-q",
                "--depth",
                "1",
                "--filter=blob:none",
                "--sparse",
                "-b",
                CPYTHON_TAG,
                CPYTHON,
                str(root),
            ],
            check=True,
        )
        subprocess.run(["git", "-C", str(root), "sparse-checkout", "set", "Doc"], check=True)
    head = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True)
    if head.strip() != CPYTHON_COMMIT:
        raise SystemExit("CPython checkout is not at the pinned commit")
    for path in sorted((root / "Doc").rglob("*.rst")):
        yield from split(path.read_text("utf-8", "replace"))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--n", type=int, default=20000)
    p.add_argument("--archive", type=Path, help="local copy of the pinned Django archive")
    p.add_argument("--cpython", type=Path, default=Path("data/cpython"))
    p.add_argument("--out", type=Path, default=Path("data/passages.jsonl"))
    a = p.parse_args()
    data = a.archive.read_bytes() if a.archive else urllib.request.urlopen(URL).read()
    if hashlib.sha256(data).hexdigest() != SHA256:
        raise SystemExit("archive hash mismatch")
    seen, rows = set(), []
    for text in [*django_docs(data), *cpython_docs(a.cpython)]:
        if text not in seen:
            seen.add(text)
            rows.append(text)
    if len(rows) < a.n:
        raise SystemExit(f"only {len(rows)} passages available")
    rows = rows[: a.n]
    a.out.parent.mkdir(exist_ok=True)
    with a.out.open("w") as f:
        for i, text in enumerate(rows):
            f.write(json.dumps({"id": i, "text": text}) + "\n")
    print(
        json.dumps(
            {
                "passages": len(rows),
                "available": len(seen),
                "words": sum(len(t.split()) for t in rows),
                "sha256": hashlib.sha256(a.out.read_bytes()).hexdigest(),
            }
        )
    )


if __name__ == "__main__":
    main()
