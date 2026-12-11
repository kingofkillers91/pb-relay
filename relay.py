"""pixeldrain -> bunkr relay worker for GitHub Actions.

Takes the slice of the manifest nobody else owns (shard 5 of 6, split again
into SUBS sub-shards by matrix index) and streams each file straight from the
eu.cc mirror into bunkr without touching disk. Publishes every finished file to
the shared ntfy topic so the Pi's master state picks it up live.

Runs 5.4 h, under the 6 h job ceiling.
"""
import concurrent.futures
import csv
import io
import json
import os
import sys
import threading
import time
import uuid
import zlib

import requests

TOKEN = os.environ["BUNKR_TOKEN"]
NTFY = "https://ntfy.sh/" + os.environ["NTFY_TOPIC"]
CSV_URL = "https://pixeldrain.com/api/file/TDV4DgRZ?download"
DONE_URL = "https://raw.githubusercontent.com/kingofkillers91/pb-relay/main/done.txt"
QUARANTINE_URL = "https://raw.githubusercontent.com/kingofkillers91/pb-relay/main/quarantine.txt"
API_HOST = "dash.bunkr.cr"
UA = "Mozilla/5.0 (X11; Linux x86_64) Chrome/131"
SHARD_N, SHARD_M = int(os.environ.get("SHARD_N", "5")), 6
SUBS = int(os.environ.get("SUBS", "6"))
SUB_R = int(os.environ.get("SUB_R", "0"))
WORKERS = 8
CHUNK = 25_000_000
STATE_PATH = "/tmp/pb_state.json"
RELAY_MIN = float(os.environ.get("RELAY_MINUTES", "324"))
DEADLINE = time.time() + RELAY_MIN * 60
MIME = {"mp4": "video/mp4", "mkv": "video/x-matroska", "mov": "video/quicktime"}

_lock = threading.Lock()
WINDOW = []          # (timestamp, bytes) of recent completions, for the heartbeat


class FileLocked(Exception):
    pass


class Transient(Exception):
    pass


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


_NODE = {"url": "", "at": 0.0}
NODE_TTL = 600
MIN_RATE = 400_000  # bytes/s; below this a source is considered stalled


def node_url():
    # bunkr's node API answers 520 on roughly one call in three under load and
    # rate-limits hard when a whole fleet asks per file. The upload node stays
    # valid for minutes, so cache it and back off instead of hammering.
    if _NODE["url"] and time.time() - _NODE["at"] < NODE_TTL:
        return _NODE["url"]
    last = None
    for attempt in range(10):
        try:
            r = requests.get(f"https://{API_HOST}/api/node", timeout=20,
                             headers={"User-Agent": UA, "token": TOKEN})
            url = r.json().get("url")
            if not url:
                time.sleep(min(5 * (attempt + 1), 30))
                continue
            probe = requests.get(url.replace("/api/upload", "/"), timeout=20)
            if probe.status_code == 502:
                last = "502"
                time.sleep(min(3 * (attempt + 1), 20))
                continue
            _NODE.update(url=url, at=time.time())
            return url
        except Exception as exc:
            last = exc
            time.sleep(min(5 * (attempt + 1), 30))
    raise RuntimeError(f"no upload node ({last})")


def pd_chunk(key, start, end, tries=4):
    want = end - start + 1
    for attempt in range(1, tries + 1):
        _t0 = time.time()
        try:
            r = requests.get(f"https://pixeldrain.com/api/file/{key}?download",
                             headers={"User-Agent": UA, "Range": f"bytes={start}-{end}"},
                             timeout=(20, 300))
            if r.status_code in (200, 206):
                dt = time.time() - _t0
                if dt > 30 and len(r.content) / dt < MIN_RATE:
                    # a trickling source keeps a worker busy for hours; retry instead
                    raise Transient(f"slow source {len(r.content) / dt / 1e6:.2f} MB/s")
                if len(r.content) == want:
                    return r.content
                raise Transient(f"short read {len(r.content)}/{want}")
            body = r.text[:400]
            if r.status_code == 403 and ("captcha" in body or "hotlink" in body):
                raise FileLocked(body)
            if r.status_code == 404:
                raise FileLocked("not_found")
            raise Transient(f"HTTP {r.status_code} {body[:120]}")
        except (FileLocked,):
            raise
        except Exception as exc:
            if attempt == tries:
                raise
            log(f"    src {start}-{end} retry {attempt}: {exc}")
            time.sleep(5 * attempt)
    raise Transient("chunk gave up")


def post_chunk(node, uid, idx, count, size, blob, name):
    fields = {"dzuuid": uid, "dzchunkindex": idx, "dztotalfilesize": size,
              "dzchunksize": CHUNK, "dztotalchunkcount": count,
              "dzchunkbyteoffset": idx * CHUNK}
    for attempt in range(1, 4):
        try:
            r = requests.post(node, data=fields,
                              files={"files[]": (name, blob, "application/octet-stream")},
                              headers={"User-Agent": UA, "token": TOKEN,
                                       "Origin": f"https://{API_HOST}",
                                       "Referer": f"https://{API_HOST}/"},
                              timeout=(20, 600))
            if r.status_code == 200 and '"success":true' in r.text:
                return
            raise Transient(f"chunk {idx+1}/{count} HTTP {r.status_code}: {r.text[:100]}")
        except Exception as exc:
            if attempt == 3:
                raise
            log(f"    up retry {attempt}: {exc}")
            time.sleep(5 * attempt)


def finish(node, uid, name, mime):
    payload = {"files": [{"uuid": uid, "original": name, "type": mime,
                          "age": "null", "filelength": "null"}]}
    for attempt in range(1, 5):
        r = requests.post(node.replace("/api/upload", "/api/upload/finishchunks"),
                          json=payload, timeout=(20, 300),
                          headers={"User-Agent": UA, "token": TOKEN,
                                   "Origin": f"https://{API_HOST}",
                                   "Referer": f"https://{API_HOST}/"})
        if r.status_code == 200 and '"url"' in r.text:
            return r.json()["files"][0]["url"]
        if r.status_code == 500:
            time.sleep(90)
            continue
        time.sleep(10 * attempt)
    raise Transient(f"finish failed {r.status_code}")


def upload_mirror(key, name, size, pad):
    """Whole-file stream from the eu.cc mirror, which ignores Range and always
    sends the full body. Measured 12-30 MB/s where pixeldrain's own free tier
    gives ~1 MB/s per IP; bytes are identical (sha256-checked on a full file)."""
    node = node_url()
    uid = uuid.uuid4().hex
    count = max(1, (size + CHUNK - 1) // CHUNK)
    mime = MIME.get(name.rsplit(".", 1)[-1].lower(), "application/octet-stream")
    r = requests.get(f"https://cdn.pixeldrain.eu.cc/{key}?download", stream=True,
                     headers={"User-Agent": UA}, timeout=(20, 300))
    try:
        if r.status_code == 403:
            raise FileLocked(r.text[:200])
        if r.status_code != 200:
            raise Transient(f"mirror HTTP {r.status_code}")
        idx, produced, buf = 0, 0, b""
        for raw in r.iter_content(1 << 20):
            if time.time() > DEADLINE:
                raise Transient("deadline")
            buf += raw
            produced += len(raw)
            while len(buf) >= CHUNK and idx < count - 1:
                post_chunk(node, uid, idx, count, size, buf[:CHUNK], name)
                buf = buf[CHUNK:]
                idx += 1
        if produced != size:
            raise Transient(f"mirror produced {produced}/{size}")
        if idx != count - 1 or len(buf) != size - (count - 1) * CHUNK:
            raise Transient(f"mirror framing off idx={idx} tail={len(buf)}")
        post_chunk(node, uid, idx, count, size, buf, name)
    finally:
        r.close()
    return finish(node, uid, name, mime)


def upload(key, name, size, pad):
    try:
        return upload_mirror(key, name, size, pad)
    except FileLocked:
        log("    locked -> zip route")
        upload_zip(node_url(), key, pad, name, size,
                   MIME.get(name.rsplit(".", 1)[-1].lower(), "application/octet-stream"))
        raise
    except _Done:
        raise
    except Exception as exc:
        log(f"    mirror unusable ({exc}); direct ranges")
    return upload_direct(key, name, size, pad)


def upload_direct(key, name, size, pad):
    node = node_url()
    uid = uuid.uuid4().hex
    count = max(1, (size + CHUNK - 1) // CHUNK)
    mime = MIME.get(name.rsplit(".", 1)[-1].lower(), "application/octet-stream")
    try:
        for i in range(count):
            if time.time() > DEADLINE:
                raise Transient("deadline")
            start = i * CHUNK
            end = min(size, start + CHUNK) - 1
            post_chunk(node, uid, i, count, size, pd_chunk(key, start, end), name)
    except FileLocked:
        log(f"    locked -> zip route")
        upload_zip(node, key, pad, name, size, mime)
        raise _Done()
    return finish(node, uid, name, mime)


class _Done(Exception):
    def __init__(self, url=None):
        self.url = url


def upload_zip(node, key, pad, name, size, mime):
    uid = uuid.uuid4().hex
    count = max(1, (size + CHUNK - 1) // CHUNK)
    r = requests.get(f"https://pixeldrain.com/api/file/{key},{pad}", stream=True,
                     timeout=(20, 900), headers={"User-Agent": UA})
    if r.status_code != 200:
        raise Transient(f"zip HTTP {r.status_code}")
    it = r.iter_content(1 << 20)
    first = next(it)
    hdr = first[:30]
    if hdr[:4] == b"PK\x05\x06":
        raise Transient("empty zip (concurrency cap)")
    if hdr[:4] != b"PK\x03\x04":
        raise Transient(f"bad zip header {hdr[:4]!r}")
    method = int.from_bytes(hdr[8:10], "little")
    nlen = int.from_bytes(hdr[26:28], "little")
    xlen = int.from_bytes(hdr[28:30], "little")
    skip = nlen + xlen
    dec = zlib.decompressobj(-15) if method == 8 else None
    idx = produced = 0
    buf = b""

    def entry_chunks():
        # The first read carries the zip header AND the start of the entry data;
        # dropping its tail truncates the deflate stream and every file dies with
        # "invalid block type" before a single byte is inflated.
        rest = first[30:]
        if rest:
            yield rest
        yield from it

    _z0 = time.time()
    for raw in entry_chunks():
        el = time.time() - _z0
        if produced and el > 120 and produced / el < MIN_RATE:
            raise Transient(f"zip source too slow ({produced / el / 1e6:.2f} MB/s)")
        if skip:
            cut = min(skip, len(raw))
            raw, skip = raw[cut:], skip - cut
            if not raw:
                continue
        piece = dec.decompress(raw) if dec else raw
        buf += piece
        produced += len(piece)
        while len(buf) >= CHUNK and idx < count:
            post_chunk(node, uid, idx, count, size, buf[:CHUNK], name)
            buf = buf[CHUNK:]
            idx += 1
        if produced >= size:
            break
    if produced != size:
        raise Transient(f"zip produced {produced}/{size}")
    post_chunk(node, uid, idx, count, size, buf, name)
    raise _Done(finish(node, uid, name, mime))


def notify(key, size, url, secs=None):
    tag = f"OK|{key}|{size}|{url}|gh{SUB_R}/{SUBS}|{secs or ''}"
    try:
        requests.post(NTFY, data=tag.encode(),
                      headers={"User-Agent": "pb-mirror"}, timeout=15)
    except Exception as exc:
        log(f"    ntfy failed: {exc}")


def notify_raw(msg):
    try:
        requests.post(NTFY, data=msg.encode(),
                      headers={"User-Agent": "pb-mirror"}, timeout=15)
    except Exception:
        pass


def done_from_ntfy():
    """Files any shard already finished, read off the shared ntfy topic."""
    try:
        r = requests.get(NTFY + "/json?poll=1", timeout=30)
        keys = set()
        for line in r.text.splitlines():
            if not line.strip():
                continue
            try:
                msg = json.loads(line).get("message") or ""
            except Exception:
                continue
            if msg.startswith("OK|"):
                keys.add(msg.split("|")[1])
        return keys
    except Exception as exc:
        log(f"ntfy read failed: {exc}")
        return set()


def done_from_url():
    """Authoritative done list published by the Pi's merge job (done.txt)."""
    try:
        r = requests.get(DONE_URL + f"?cb={int(time.time())}", timeout=30)
        if r.ok:
            return {ln.strip() for ln in r.text.splitlines() if ln.strip()}
        log(f"done.txt http {r.status_code}")
    except Exception as exc:
        log(f"done.txt read failed: {exc}")
    return set()


def quarantined_from_url():
    """Keys whose source stream keeps failing to decompress; retrying wastes egress."""
    try:
        r = requests.get(QUARANTINE_URL + f"?cb={int(time.time())}", timeout=30)
        if r.ok:
            return {ln.strip() for ln in r.text.splitlines() if ln.strip()}
        log(f"quarantine.txt http {r.status_code}")
    except Exception as exc:
        log(f"quarantine.txt read failed: {exc}")
    return set()


def main():
    csv_bytes = requests.get(CSV_URL, timeout=120).content
    rows = list(csv.DictReader(io.StringIO(csv_bytes.decode("utf-8", "ignore"))))
    jobs = {}
    for r in rows:
        k = r["link"].rstrip("/").rsplit("/", 1)[-1].strip()
        jobs[k] = {"name": r["name"], "size": int(r["size"])}
    log(f"manifest {len(jobs)} files, {sum(j['size'] for j in jobs.values())/1e12:.2f} TB")
    pad = min(jobs, key=lambda k: jobs[k]["size"])

    state = {}
    if os.path.exists(STATE_PATH):
        state = json.load(open(STATE_PATH))
    seen = done_from_ntfy() | done_from_url()
    quar = quarantined_from_url()
    log(f"{len(seen)} files already done (ntfy + done.txt), {len(quar)} quarantined")
    work = [k for k in sorted(jobs, key=lambda k: jobs[k]["size"])
            if k not in state and k not in seen and k not in quar
            and sum(k.encode()) % SHARD_M == SHARD_N
            and (sum(k.encode()) // SHARD_M) % SUBS == SUB_R]
    log(f"shard {SHARD_N}/{SHARD_M} sub {SUB_R}/{SUBS}: {len(work)} files to do, {WORKERS} workers")

    def save():
        tmp = STATE_PATH + ".part"
        with open(tmp, "w") as fh:
            json.dump(state, fh)
        os.replace(tmp, STATE_PATH)

    def run(key):
        meta = jobs[key]
        t0 = time.time()
        try:
            url = upload(key, meta["name"], meta["size"], pad)
        except _Done as d:
            url = d.url
        except Transient as exc:
            log(f"SKIP {meta['name'][:50]}: {exc}")
            notify_raw(f"SKIP|{SHARD_N}/{SHARD_M}|{key}|{str(exc)[:120]}")
            return
        except Exception as exc:
            log(f"FAIL {meta['name'][:50]}: {type(exc).__name__}: {exc}")
            notify_raw(f"FAIL|{SHARD_N}/{SHARD_M}|{key}|{type(exc).__name__}: {str(exc)[:100]}")
            return
        secs = round(time.time() - t0, 1)
        with _lock:
            state[key] = {"status": "uploaded", "bunkr": url, "size": meta["size"],
                          "name": meta["name"], "seconds": secs,
                          "finished": time.strftime("%Y-%m-%dT%H:%M:%S")}
            if secs > 1:
                WINDOW.append((time.time(), meta["size"]))
            save()
        notify(key, meta["size"], url, secs)
        log(f"OK {meta['name'][:50]} {secs}s {meta['size']/max(secs,1)/1e6:.1f} MB/s {url}")

    def beat():
        while time.time() < DEADLINE:
            time.sleep(300)
            now = time.time()
            with _lock:
                done_n = sum(1 for v in state.values() if v["status"] == "uploaded")
                recent = [(t, b) for t, b in WINDOW if now - t <= 900]
                WINDOW[:] = recent
            mb = sum(b for _, b in recent) / 900 / 1e6
            notify_raw(f"HB|gh{SUB_R}/{SUBS}|{done_n}|{mb:.1f}")

    threading.Thread(target=beat, daemon=True).start()

    with concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = []
        for k in work:
            if time.time() > DEADLINE:
                break
            futures.append(pool.submit(run, k))
            time.sleep(1)
        for f in futures:
            f.result()
    log(f"session done: {sum(1 for v in state.values() if v['status']=='uploaded')} uploaded")


if __name__ == "__main__":
    if SUB_R >= SUBS:
        raise SystemExit(0)
    main()