"""Downloads Amazon Reviews 2023 (McAuley Lab) reviews and metadata for the chosen categories.

1. The .jsonl.gz is downloaded to data/raw/_downloads/ with HTTP Range resume: a dropped
   connection continues where it stopped instead of starting again.
2. It is then re-written as chunks of source.chunk_lines lines: gzip files are not
   splittable, so one big file would be parsed by a single Spark task.
A _SUCCESS marker per folder makes the whole step idempotent.
With --max-lines the file is streamed and cut early (quick samples, no full download).

Layout: data/raw/<category>/{reviews,meta}/part-00000.jsonl.gz
"""
from __future__ import annotations

import gzip
import time
from pathlib import Path

import requests

from t4a import config, metrics

KINDS = {"reviews": "review_categories/{c}.jsonl.gz", "meta": "meta_categories/meta_{c}.jsonl.gz"}


def fetch(url: str, target: Path, retries: int = 1000) -> int:
    """Resumable download; returns the file size."""
    target.parent.mkdir(parents=True, exist_ok=True)
    total = int(requests.head(url, timeout=60, allow_redirects=True).headers.get("Content-Length", 0))
    if target.exists() and total and target.stat().st_size == total:
        return total
    last_print = 0.0
    for attempt in range(retries):
        have = target.stat().st_size if target.exists() else 0
        if total and have >= total:
            break
        try:
            headers = {"Range": f"bytes={have}-"} if have else {}
            with requests.get(url, headers=headers, stream=True, timeout=60) as r:
                if have and r.status_code != 206:      # server ignored the range: start again
                    have = 0
                r.raise_for_status()
                with open(target, "ab" if have else "wb") as fh:
                    for block in r.iter_content(1 << 20):
                        fh.write(block)
                        have += len(block)
                        if time.time() - last_print > 15:
                            last_print = time.time()
                            print(f"[download] {target.name}: {have / 2**20:,.0f} / {total / 2**20:,.0f} MB", flush=True)
        except (requests.RequestException, OSError) as exc:
            print(f"[download] {target.name}: connection lost at {have / 2**20:,.0f} MB ({exc.__class__.__name__}), "
                  f"resuming (attempt {attempt + 1})", flush=True)
            time.sleep(min(5 * (attempt + 1), 60))
    if total and target.stat().st_size != total:
        raise RuntimeError(f"incomplete download {target}: {target.stat().st_size} of {total} bytes")
    return target.stat().st_size


def rechunk(lines_iter, out: Path, chunk_lines: int, max_lines: int | None = None) -> tuple[int, int]:
    for old in out.glob("part-*.jsonl.gz"):
        old.unlink()
    lines, part, fh = 0, -1, None
    for line in lines_iter:
        if fh is None or (chunk_lines and lines % chunk_lines == 0):
            if fh:
                fh.close()
            part += 1
            fh = gzip.open(out / f"part-{part:05d}.jsonl.gz", "wb", compresslevel=1)
        fh.write(line)
        lines += 1
        if max_lines and lines >= max_lines:
            break
    if fh:
        fh.close()
    return lines, part + 1


def download(category: str, kind: str, chunk_lines: int, max_lines: int | None = None, keep: bool = False) -> int:
    url = f"{config.load()['source']['base_url']}/{KINDS[kind].format(c=category)}"
    raw = Path(config.path("raw"))
    out = raw / category / kind
    if (out / "_SYNTHETIC").exists():           # synthetic stand-in: replace it by the real data
        print(f"[download] {category}/{kind}: removing synthetic data")
        for f in out.iterdir():
            f.unlink()
    if (out / "_SUCCESS").exists():
        print(f"[download] {category}/{kind}: already complete")
        return 0
    out.mkdir(parents=True, exist_ok=True)
    with metrics.track("download", category=category, kind=kind, url=url, max_lines=max_lines) as m:
        if max_lines:                                  # sample: stream and stop early
            with requests.get(url, stream=True, timeout=60) as r:
                r.raise_for_status()
                r.raw.decode_content = False
                with gzip.GzipFile(fileobj=r.raw) as src:
                    lines, files = rechunk(src, out, chunk_lines, max_lines)
        else:
            gz = raw / "_downloads" / url.rsplit("/", 1)[1]
            m["compressed_mb"] = round(fetch(url, gz) / 2**20, 1)
            with gzip.open(gz, "rb") as src:
                lines, files = rechunk(src, out, chunk_lines)
            if not keep:
                gz.unlink()
        (out / "_SUCCESS").write_text(f"{lines}\n")
        m.update(lines=lines, files=files)
    print(f"[download] {category}/{kind}: {lines:,} lines in {files} files")
    return lines


def main(args) -> None:
    cfg = config.load()
    categories = args.categories.split(",") if args.categories else cfg["categories"]
    chunk = args.chunk_lines if args.chunk_lines is not None else cfg["source"]["chunk_lines"]
    for c in categories:
        for kind in ("meta", "reviews"):
            download(c, kind, chunk, args.max_lines)
