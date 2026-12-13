#!/usr/bin/env python3
"""pixeldrain -> filester.me relay worker (streaming, no disk staging).

Uploads one shard of the pending list. Source bytes are streamed straight from
pixeldrain into a multipart POST, so nothing is staged on disk and a 7 GB file
does not need 7 GB of runner space.

  FILESTER_TOKEN   optional API key; guest uploads work without it
  SHARD_N/SHARD_M  shard selector (default 2/6)
  SUBS             total subscriptions (unused here, kept for parity)
  MINUTES          wall-clock budget for this run
"""
import csv
import io
import json
import os
import re
import sys
import time
import uuid
import zlib

import requests

API = os.environ.get("FILESTER_API", "https://u1.filester.me/api/v1/upload")
TOKEN = os.environ.get("FILESTER_TOKEN", "").strip()
NTFY = "https://ntfy.sh/pbmerge-46c424d109c089ea"
CSV_URL = os.environ.get("PB_CSV_URL",
                         "https://raw.githubusercontent.com/kingofkillers91/pb-relay-b/main/plans/manifest.csv")
DONE_URL = "https://raw.githubusercontent.com/kingofkillers91/pb-relay/main/done.txt"
QUARANTINE_URL = "https://raw.githubusercontent.com/kingofkillers91/pb-relay/main/quarantine.txt"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"

SHARD_N = int(os.environ.get("SHARD_N", "2"))
SHARD_M = int(os.environ.get("SHARD_M", "6"))
SUBS = int(os.environ.get("SUBS", "1"))
SUB_R = int(os.environ.get("SUB_R", "0"))
# one worker per sub: split each hash shard into SUBS lanes without overlap
MOD = SHARD_M * SUBS
IDX = (SUB_R * SHARD_M + SHARD_N) % MOD
LANE = os.environ.get("LANE", f"fs{SUB_R}.{SHARD_N}/{SHARD_M}")
MINUTES = int(os.environ.get("MINUTES", "300"))  # 0 = run until the bucket is empty
DEADLINE = time.time() + (MINUTES if MINUTES > 0 else 7 * 24 * 60) * 60
STATE_PATH = os.environ.get("STATE_PATH", "/tmp/pb_fs_state.json")
MIN_RATE = 120_000        # bytes/s averaged over the first 90 s; slower sources are abandoned
FILE_BUDGET = 5400          # hard cap per file, seconds (5 GB needs 83 min at the 1 MB/s source cap)
CHUNK = 1 << 20
# staging dir: /tmp is tmpfs on the Pi, so a 5 GB file there would eat RAM
STAGE = os.environ.get("PB_STAGE", "/tmp")
GB_SLACK = 2_000_000_000
# The old 10 GiB guard was a guess, not a measured limit: filester served back an
# 11.77 GB upload intact (its own page reads 10.96 GB). 36 files / 463 GB were parked
# behind it, so the cap is env-tunable now and defaults to what this library needs.
MAX_BYTES = int(os.environ.get("PB_MAX_GB", "40")) * 1024 ** 3
# filester.me hard per-file limit: 11264 MiB. Bigger files are rejected at init
# (v1 with "request body too large", v2 with 413 too_large) after the whole body
# is uploaded — never attempt them.
HOSTER_LIMIT = int(os.environ.get("PB_HOSTER_LIMIT", "11808956928"))
# v2 chunked upload (wu1.filester.me, guest, parallel streams) for files above this
V2_MIN = int(os.environ.get("PB_V2_MIN_GB", "1")) * 1000 ** 3
V2_BASE = os.environ.get("PB_V2_BASE", "https://wu1.filester.me/upload")
FS_UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) Firefox/125.0"}
PROGRESS = {"bytes": 0}
RANGE_BUDGET = 5400         # pixeldrain caps 1-2 MB/s per source IP, so an 850 MB range can take 45-80 min
# locked files only stream through pixeldrain.com, which the Pi cannot reach:
# let those hosts skip them instead of failing the key
NO_ZIP = os.environ.get("PB_NO_ZIP") == "1"


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def upload_v2(path, name, size):
    """filester v2 chunked upload (guest, no token): init -> parallel PUT chunks ->
    finish. Bypasses the single-request body cap; ~4x faster than upload_path.
    Returns the filester URL. Raises RuntimeError on unrecoverable failure."""
    import threading
    from concurrent.futures import ThreadPoolExecutor
    tls = threading.local()

    def sess():
        if not hasattr(tls, "s"):
            tls.s = requests.Session()
            tls.s.headers.update(FS_UA)
        return tls.s

    r = sess().post(V2_BASE + "/init",
                    json={"filename": name, "size": size, "folder": ""}, timeout=30)
    if r.status_code != 200:
        raise RuntimeError(f"v2 init http {r.status_code} {r.text[:120]!r}")
    plan = r.json()
    uid = str(plan["id"])
    cs = int(plan["chunk_size"])
    total = int(plan["total_chunks"])
    par = max(1, min(int(plan.get("parallel", 3)), 6))

    def put(i):
        with open(path, "rb") as fh:
            fh.seek(i * cs)
            piece = fh.read(min(cs, size - i * cs))
        last = None
        for attempt in range(5):
            try:
                rr = sess().put(V2_BASE + "/chunk", data=piece, timeout=600,
                                headers={"X-Upload-Id": uid, "X-Chunk-Index": str(i),
                                         "Content-Type": "application/octet-stream"})
                if rr.status_code in (200, 201, 202, 204):
                    PROGRESS["bytes"] += len(piece)
                    return
                last = f"http {rr.status_code} {rr.text[:100]!r}"
            except Exception as exc:
                last = f"{type(exc).__name__}: {str(exc)[:100]}"
            time.sleep(2 * (attempt + 1))
        raise RuntimeError(f"v2 chunk {i}/{total} failed: {last}")

    with ThreadPoolExecutor(par) as ex:
        list(ex.map(put, range(total)))

    for rnd in range(3):
        rr = sess().post(V2_BASE + "/finish", headers={"X-Upload-Id": uid}, timeout=120)
        if rr.status_code == 200:
            j = rr.json()
            url = j.get("url") or j.get("link")
            if not url:
                raise RuntimeError(f"v2 finish no url: {rr.text[:150]!r}")
            return url
        if rr.status_code == 202:  # server still assembling; poll
            deadline = time.time() + 1200
            while time.time() < deadline:
                time.sleep(2)
                rr = sess().post(V2_BASE + "/finish", headers={"X-Upload-Id": uid}, timeout=120)
                if rr.status_code == 200:
                    j = rr.json()
                    url = j.get("url") or j.get("link")
                    if not url:
                        raise RuntimeError(f"v2 finish no url: {rr.text[:150]!r}")
                    return url
                if rr.status_code != 202:
                    break
            continue
        if rr.status_code == 409:  # gaps: re-PUT everything once more
            log(f"v2 finish 409 (gaps), re-PUT {total} chunks")
            with ThreadPoolExecutor(par) as ex:
                list(ex.map(put, range(total)))
            continue
        raise RuntimeError(f"v2 finish http {rr.status_code} {rr.text[:150]!r}")
    raise RuntimeError("v2 finish timed out")


def notify(line):
    try:
        requests.post(NTFY, data=line.encode(),
                      headers={"User-Agent": "pb-fs"}, timeout=15)
    except Exception as exc:
        log(f"    ntfy failed: {exc}")


def load_state():
    try:
        with open(STATE_PATH) as fh:
            return json.load(fh)
    except Exception:
        return {}


def save_state(state):
    tmp = STATE_PATH + ".partial"
    with open(tmp, "w") as fh:
        json.dump(state, fh)
    os.replace(tmp, STATE_PATH)


def seen_keys():
    keys = set()
    try:
        r = requests.get(DONE_URL + f"?cb={int(time.time())}", timeout=30)
        if r.ok:
            keys |= {ln.strip() for ln in r.text.splitlines() if ln.strip()}
    except Exception as exc:
        log(f"done.txt read failed: {exc}")
    try:
        r = requests.get(QUARANTINE_URL + f"?cb={int(time.time())}", timeout=30)
        if r.ok:
            keys |= {ln.strip() for ln in r.text.splitlines() if ln.strip()}
    except Exception as exc:
        log(f"quarantine.txt read failed: {exc}")
    return keys


def manifest():
    r = requests.get(CSV_URL, timeout=120)
    r.raise_for_status()
    jobs = {}
    for row in csv.DictReader(io.StringIO(r.content.decode("utf-8", "ignore"))):
        key = row["link"].rstrip("/").rsplit("/", 1)[-1]
        jobs[key] = {"name": row["name"], "size": int(row["size"])}
    return jobs


class SlowSource(Exception):
    pass


def mirror_stream(key, size):
    """Yield bytes from the eu.cc mirror (plain body, no zip)."""
    r = requests.get(f"https://cdn.pixeldrain.eu.cc/{key}?download", stream=True,
                     headers={"User-Agent": UA}, timeout=(20, 120), allow_redirects=True)
    if r.status_code != 200:
        raise SlowSource(f"mirror http {r.status_code}")
    return r


def zip_stream(key, pad, size):
    """Yield inflated bytes from pixeldrain's zip route (locked files)."""
    r = requests.get(f"https://pixeldrain.com/api/file/{key},{pad}", stream=True,
                     timeout=(20, 120), headers={"User-Agent": UA})
    if r.status_code != 200:
        raise SlowSource(f"zip http {r.status_code}")
    it = r.iter_content(CHUNK)
    first = next(it)
    hdr = first[:30]
    if hdr[:4] != b"PK\x03\x04":
        raise SlowSource(f"bad zip header {hdr[:4]!r}")
    method = int.from_bytes(hdr[8:10], "little")
    nlen = int.from_bytes(hdr[26:28], "little")
    xlen = int.from_bytes(hdr[28:30], "little")
    skip = nlen + xlen
    dec = zlib.decompressobj(-15) if method == 8 else None

    def gen():
        # lazily inflate; never hold the whole stream in memory
        left = skip
        pending = first[30:]
        while True:
            if pending:
                raw, pending = pending, b""
            else:
                raw = next(it, b"")
                if not raw:
                    return
            if left:
                cut = min(left, len(raw))
                raw = raw[cut:]
                left -= cut
                if not raw:
                    continue
            yield dec.decompress(raw) if dec else raw

    class _Stream(io.RawIOBase):
        def __init__(self):
            self.gen = gen()

        def read(self, n=-1):
            try:
                return next(self.gen)
            except StopIteration:
                return b""

    return r, _Stream()


class GuardedReader:
    """File-like wrapper that aborts a source which stalls or trickles."""

    def __init__(self, resp, stream, label):
        self.resp = resp
        self.stream = stream
        self.label = label
        self.t0 = time.time()
        self.n = 0
        self.done = False

    def read(self, n=CHUNK):
        if self.done:
            return b""
        try:
            if hasattr(self.stream, "read"):
                chunk = self.stream.read(n)
            else:
                chunk = next(self.stream)
        except StopIteration:
            self.done = True
            return b""
        except Exception as exc:
            raise SlowSource(f"{self.label} broke: {exc}") from exc
        if not chunk:
            self.done = True
            return b""
        self.n += len(chunk)
        elapsed = time.time() - self.t0
        if elapsed > FILE_BUDGET:
            raise SlowSource(f"{self.label} exceeded {FILE_BUDGET}s")
        if elapsed > 90 and self.n / elapsed < MIN_RATE:
            raise SlowSource(f"{self.label} trickling {self.n / elapsed / 1e6:.2f} MB/s")
        return chunk


def upload(opener, name, size):
    """Stream a multipart body with an explicit Content-Length.

    `opener` is a zero-arg callable returning a fresh file-like reader for each
    attempt, so a retry can re-open a network stream instead of rewinding a
    half-consumed one.

    requests turns a generator body into chunked encoding, which filester
    rejects with 400, so the POST is written by hand over http.client.
    """
    from urllib.parse import urlparse
    import http.client

    parsed = urlparse(API)
    boundary = "----pbfs" + uuid.uuid4().hex
    head = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{name}"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode()
    tail = f"\r\n--{boundary}--\r\n".encode()
    total = len(head) + size + len(tail)

    last = None
    for attempt in range(1, 4):
        conn = None
        path_reader = None
        try:
            path_reader = opener()
            # filester can take minutes to acknowledge a 5 GB body; a short read timeout
            # here aborted healthy uploads
            conn = http.client.HTTPSConnection(parsed.hostname, parsed.port or 443, timeout=900)
            conn.putrequest("POST", parsed.path)
            conn.putheader("Content-Type", f"multipart/form-data; boundary={boundary}")
            conn.putheader("Content-Length", str(total))
            conn.putheader("User-Agent", UA)
            if TOKEN:
                conn.putheader("Authorization", f"Bearer {TOKEN}")
            conn.endheaders()
            conn.send(head)
            while True:
                chunk = path_reader.read(CHUNK)
                if not chunk:
                    break
                conn.send(chunk)
            conn.send(tail)

            resp = conn.getresponse()
            body = resp.read()
            if resp.status in (408, 500, 502, 503, 504):
                last = f"http {resp.status}"
                time.sleep(20)
                continue
            if resp.status == 429:
                wait = int(resp.getheader("Retry-After") or 60)
                log(f"    429, waiting {wait}s")
                time.sleep(min(wait, 300))
                last = "429"
                continue
            if resp.status in (200, 201):
                j = json.loads(body.decode("utf-8", "ignore"))
                if j.get("success") and j.get("url"):
                    return j["url"]
                last = j
            else:
                last = f"http {resp.status} {body[:120]!r}"
        except Exception as exc:
            last = exc
        finally:
            if conn is not None:
                conn.close()
        log(f"    upload attempt {attempt} failed: {last}")
        time.sleep(5 * attempt)
    raise RuntimeError(f"filester upload failed ({last})")



def _range_worker(key, start, end, path, results, idx):
    """Fetch one byte slice, resuming after a reconnect.

    The mirror sometimes hands a connection a node throttled to ~1 MB/s. Aborting
    without resume threw the bytes away and, on a 3.6 GB range, meant a lane could
    loop for hours; keeping the offset means a slow node still finishes the slice
    and only a genuinely dead one (under 0.4 MB/s) gets dropped."""
    tries = 6
    done = 0
    want_all = end - start + 1
    deadline = time.time() + RANGE_BUDGET
    last = None
    for attempt in range(1, tries + 1):
        try:
            pos = start + done
            if pos > end:
                break
            r = requests.get(f"https://cdn.pixeldrain.eu.cc/{key}?download", stream=True,
                             headers={"User-Agent": UA, "Range": f"bytes={pos}-{end}"},
                             timeout=(20, 120), allow_redirects=True)
            if r.status_code not in (200, 206):
                raise RuntimeError(f"mirror http {r.status_code}")
            want = end - pos + 1
            # a 200 answer means the mirror ignored Range and is sending from byte 0,
            # so drop the bytes that belong to another worker
            skip = pos if r.status_code == 200 and pos else 0
            t0 = time.time()
            got = 0
            with open(path, "r+b") as fh:
                fh.seek(pos)
                for chunk in r.iter_content(CHUNK):
                    if skip:
                        if len(chunk) <= skip:
                            skip -= len(chunk)
                            continue
                        chunk = chunk[skip:]
                        skip = 0
                    take = min(len(chunk), want - got)
                    if take <= 0:
                        break
                    fh.write(chunk[:take])
                    got += take
                    done += take
                    PROGRESS["bytes"] += take
                    if got >= want:
                        break
                    el = time.time() - t0
                    if el > 30 and got / el < 400_000:
                        raise RuntimeError(f"dead node {got/el/1e6:.2f} MB/s")
                    if time.time() > deadline:
                        raise RuntimeError(f"range stalled at {got/1e6:.0f} MB")
            r.close()
            if done >= want_all:
                results[idx] = True
                return
            last = f"short range {got}/{want}"
        except Exception as exc:
            last = exc
        time.sleep(3 * attempt)
    results[idx] = f"{last}"


def fetch_parallel(key, size, path, conns=None):
    conns = conns or int(os.environ.get("PB_CONNS", "2"))
    """Download with parallel range requests so the POST stays under the timeout."""
    import threading
    step = size // conns + 1
    bounds = []
    for i in range(conns):
        start = i * step
        end = min(size - 1, start + step - 1)
        if start > end:
            break
        bounds.append((start, end))
    with open(path, "wb") as fh:
        fh.truncate(size)
    results = [None] * len(bounds)
    threads = []
    for i, (a, b) in enumerate(bounds):
        t = threading.Thread(target=_range_worker, args=(key, a, b, path, results, i), daemon=True)
        t.start()
        threads.append(t)
    for th in threads:
        th.join(timeout=RANGE_BUDGET + 60)
    bad = [r for r in results if r is not True]
    if any(th.is_alive() for th in threads):
        bad.append("range thread still running after the budget")
    if bad:
        raise RuntimeError(f"ranges failed: {bad[0]}")
    if os.path.getsize(path) > size:
        os.truncate(path, size)
    if os.path.getsize(path) != size:
        raise RuntimeError("size mismatch after download")


def fetch_zip_to_disk(key, pad, size, path):
    resp, stream = zip_stream(key, pad, size)
    reader = GuardedReader(resp, stream, "zip")
    try:
        with open(path, "wb") as fh:
            while True:
                chunk = reader.read(CHUNK)
                if not chunk:
                    break
                fh.write(chunk)
    finally:
        resp.close()
    if os.path.getsize(path) != size:
        raise RuntimeError(f"size mismatch {os.path.getsize(path)}/{size}")


def upload_path(path, name, size):
    class F:
        def __init__(self, fh):
            self.fh = fh

        def read(self, n=-1):
            return self.fh.read(n)

        def close(self):
            self.fh.close()

    return upload(lambda: F(open(path, "rb")), name, size)


class ExactReader:
    """Pass through exactly `size` bytes and fail loudly if the source is short.

    A short body would leave the multipart Content-Length unsatisfied, which the
    server answers with a broken pipe minutes later; raising here turns that into
    a fast retry on the next attempt.
    """

    def __init__(self, reader, size, label):
        self.reader = reader
        self.size = size
        self.label = label
        self.n = 0

    def read(self, n=CHUNK):
        if self.n >= self.size:
            return b""
        chunk = self.reader.read(n)
        if not chunk:
            raise SlowSource(f"{self.label} ended at {self.n}/{self.size} bytes")
        if self.n + len(chunk) > self.size:
            chunk = chunk[: self.size - self.n]
        self.n += len(chunk)
        return chunk

    def close(self):
        closer = getattr(self.reader, "close", None)
        if closer:
            closer()
        resp = getattr(self.reader, "resp", None)
        if resp is not None:
            resp.close()


def upload_zip(key, pad, size, name):
    """Stream the zip route straight into the multipart POST: no disk, no staging."""
    holder = {}

    def opener():
        resp, stream = zip_stream(key, pad, size)
        holder["resp"] = resp
        return ExactReader(GuardedReader(resp, stream, "zip"), size, "zip")

    try:
        return upload(opener, name, size)
    finally:
        resp = holder.get("resp")
        if resp is not None:
            resp.close()

def main():
    if SUB_R >= SUBS:
        log(f"sub {SUB_R} >= subs {SUBS}, nothing to own")
        return 0
    log(f"lane {LANE} bucket {IDX}/{MOD} minutes={MINUTES} guest={not TOKEN}")
    jobs = manifest()
    seen = seen_keys()
    state = load_state()
    plan = os.environ.get("PB_PLAN", "").strip()
    if plan:
        # fixed chunk from plans/, used for the tail where hash buckets leave most
        # lanes with an empty or half-empty list while others sit behind 40 GB
        pbase = os.environ.get(
            "PB_PLAN_BASE",
            "https://raw.githubusercontent.com/kingofkillers91/pb-relay/main/plans")
        url = f"{pbase.rstrip('/')}/{plan}"
        txt = requests.get(url, timeout=60).text
        keys = [k for k in (x.strip() for x in txt.split()) if k in jobs]
        log(f"plan {plan}: {len(keys)} keys, {sum(jobs[k]['size'] for k in keys)/1e9:.0f} GB")
    else:
        keys = [k for k in jobs if sum(k.encode()) % MOD == IDX]
    keys.sort(key=lambda k: jobs[k]["size"])
    work = [k for k in keys if k not in seen and state.get(k, {}).get("status") != "ok"]
    log(f"{len(jobs)} files in manifest, shard has {len(keys)}, {len(work)} to do, "
        f"{len(seen)} skipped (done+quarantine)")
    if not work:
        return 0

    pad = min(jobs, key=lambda k: jobs[k]["size"])
    done_n = 0
    import threading

    def _beat():
        last_t, last_b = time.time(), 0
        while True:
            time.sleep(300)
            b = PROGRESS["bytes"]
            rate = (b - last_b) / max(time.time() - last_t, 1) / 1e6
            last_t, last_b = time.time(), b
            notify(f"HB|{LANE}|{done_n}|{rate:.1f}")

    threading.Thread(target=_beat, daemon=True).start()
    last_seen = time.time()
    for key in work:
        # done.txt is republished every few minutes; re-read it so this lane
        # stops picking files another lane finished while it was uploading
        if time.time() - last_seen > 300:
            fresh = seen_keys()
            if fresh:
                seen = fresh
            last_seen = time.time()
        if key in seen:
            continue
        if time.time() > DEADLINE:
            log("time budget reached")
            break
        meta = jobs[key]
        name = re.sub(r'["\r\n]', "_", meta["name"])
        size = meta["size"]
        if size > MAX_BYTES:
            log(f"{key} {size / 1e9:.2f} GB exceeds the {MAX_BYTES / 1e9:.0f} GB cap, skipping")
            state[key] = {"status": "too_big"}
            continue
        if size > HOSTER_LIMIT:
            # filester rejects any file over 11264 MiB at init, after the whole body
            # was uploaded — burning 20+ min per attempt. Park it, never retry.
            log(f"{key} {size / 1e9:.2f} GB exceeds the filester per-file limit; parking")
            notify(f"SKIP|{LANE}|{key}|too_big_hoster")
            state[key] = {"status": "too_big_hoster"}
            save_state(state)
            continue
        import shutil
        free = shutil.disk_usage(STAGE).free
        # the zip route streams straight into the upload, so a full disk no longer
        # parks the lane: it just means skip the staged (mirror) path for this file
        disk_ok = free >= size + GB_SLACK
        t0 = time.time()
        tmp = os.path.join(STAGE, f"pbfs_{key}.part")
        url = None
        try:
            if not disk_ok:
                raise SlowSource(f"disk tight ({free/1e9:.1f} GB free)")
            fetch_parallel(key, size, tmp)
            log(f"{key} fetched in {time.time() - t0:.0f}s, uploading")
            if size > V2_MIN:
                try:
                    url = upload_v2(tmp, name, size)
                except Exception as exc:
                    log(f"{key} v2 upload failed ({str(exc)[:120]}); falling back to v1")
                    url = upload_path(tmp, name, size)
            else:
                url = upload_path(tmp, name, size)
        except Exception as exc:
            msg = str(exc)
            locked_src = NO_ZIP and ("mirror http 403" in msg or "mirror http 404" in msg)
            if locked_src:
                # hotlink-limited files still stream through the zip route: the mirror
                # 403s but pixeldrain.com/api/file/<key>,<pad> returns 200
                log(f"{key} is locked on the mirror ({msg[-3:]}); streaming the zip route")
            elif "disk tight" in msg:
                log(f"{key} {STAGE} full; streaming the zip route with no staging")
            else:
                log(f"{key} mirror fetch failed ({exc}); streaming the zip route")
            try:
                url = upload_zip(key, pad, size, name)
            except Exception as exc2:
                if locked_src:
                    log(f"{key} locked both ways ({exc2}); needs a captcha")
                    notify(f"LOCK|{LANE}|{key}")
                else:
                    log(f"{key} FAILED: {exc2}")
                    notify(f"FAIL|{LANE}|{key}|error: {str(exc2)[:150]}")
                    state[key] = {"status": "failed", "err": str(exc2)[:150]}
                    save_state(state)
                continue
        finally:
            try:
                os.remove(tmp)
            except OSError:
                pass

        secs = int(time.time() - t0)
        state[key] = {"status": "ok", "url": url, "secs": secs}
        save_state(state)
        done_n += 1
        notify(f"OK|{key}|{size}|{url}|{LANE}|{secs}")
        log(f"{key} ok in {secs}s -> {url} ({done_n} this run)")
        notify(f"HB|{LANE}|{done_n}|{size / secs / 1e6 if secs else 0:.1f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
