#!/usr/bin/env python3
"""Measure what a GitHub runner actually gets: mirror range speed + a POST."""
import concurrent.futures
import os
import json
import time
import urllib.request

CSV = "https://cdn.pixeldrain.eu.cc/TDV4DgRZ?download"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36"
PER = 8 << 20  # 8 MB per range


def manifest():
    req = urllib.request.Request(CSV, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=60) as r:
        text = r.read().decode("utf-8", "replace")
    import csv, io
    rows = []
    for rec in csv.DictReader(io.StringIO(text)):
        link = (rec.get("link") or "").rstrip("/").split("/")[-1]
        try:
            size = int(rec.get("size") or 0)
        except ValueError:
            continue
        if size and link:
            rows.append((size, rec.get("name", ""), link))
    return rows


HOST = os.environ.get("PB_PROBE_HOST", "https://cdn.pixeldrain.eu.cc")


def one(key, start, end):
    t0 = time.time()
    req = urllib.request.Request(f"{HOST}/{key}?download",
                                 headers={"User-Agent": UA, "Range": f"bytes={start}-{end}"})
    with urllib.request.urlopen(req, timeout=90) as r:
        data = r.read()
    dt = max(time.time() - t0, 0.001)
    return r.status, len(data), len(data) / dt / 1e6


def main():
    rows = manifest()
    print(f"manifest {len(rows)} rows")
    size, name, key = rows[len(rows) // 2]
    print(f"key {key} size {size/1e9:.2f} GB host {HOST}")
    t0 = time.time()
    with concurrent.futures.ThreadPoolExecutor(6) as ex:
        futs = [ex.submit(one, key, i * PER, (i + 1) * PER - 1) for i in range(6)]
        for f in futs:
            try:
                st, n, mb = f.result(timeout=120)
                print(f"  range: {st} {n/1e6:.1f} MB {mb:.2f} MB/s")
            except Exception as exc:
                print(f"  range FAILED: {type(exc).__name__}: {exc}")
    print(f"total {time.time()-t0:.1f}s")


main()
