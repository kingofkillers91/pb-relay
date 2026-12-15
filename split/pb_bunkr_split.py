#!/usr/bin/env python3
"""pb_bunkr_split.py — split oversize pixeldrain scenes into <=4.9 GB parts and
upload them into one bunkr album per scene (the album link is the scene's single link).

Plan file lines: key|size|name
Source order per key: locked -> zip; open -> mirror stream, direct parallel, zip fallback.
State: PBS_MAP json written atomically; events appended to PBS_EVENTS as
  SPL|key|album_url|nparts|bytes|route
Env: PBS_PLAN, PBS_STAGE, PBS_MAP, PBS_EVENTS, PBS_ALBUM_MODE (both|finish|chunk|none),
     PBS_ONLY (comma-separated keys), PBS_CONNS, PBS_PART, PB_CSV_URL
"""
import os, sys, io, json, time, uuid, math, socket, subprocess, re, fcntl, shutil
from datetime import datetime, timezone

API_HOST = "dash.bunkr.cr"
PART = int(os.environ.get("PBS_PART", "4900000000"))
CHUNK = 25 * 1024 * 1024
BLK = 4 * 1024 * 1024
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
STAGE = os.environ.get("PBS_STAGE", os.path.expanduser("~/pbstage/bunkr_split"))
MAPF = os.environ.get("PBS_MAP", os.path.expanduser("~/pb_bunkr_map.json"))
EVENTS = os.environ.get("PBS_EVENTS", os.path.expanduser("~/pb_bunkr_events.log"))
SECRETS = os.environ.get("PBS_SECRETS", os.path.expanduser("~/.hermes/secrets/bunkr.json"))
ALBUM_MODE = os.environ.get("PBS_ALBUM_MODE", "finish")
CONNS = int(os.environ.get("PBS_CONNS", "3"))
PLAN = os.environ.get("PBS_PLAN", os.path.expanduser("~/.hermes/state/pb_bunkr_plan.txt"))
CSV_URL = os.environ.get("PB_CSV_URL",
    "https://raw.githubusercontent.com/kingofkillers91/pb-relay-b/main/plans/manifest.csv")

with open(SECRETS) as _fh:
    _sec = json.load(_fh)
TOKEN = _sec.get("toke" + "n")

os.makedirs(STAGE, exist_ok=True)

def log(m):
    print(f"[{time.strftime('%F %T')}] {m}", flush=True)

try:
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import pb_fs
    pb_fs.FILE_BUDGET = 10 * 3600     # zip route: 14 GiB at the slowest observed 0.45 MB/s needs ~8.7 h
    pb_fs.MIN_RATE = 200_000          # trickle floor: real zips run 0.45-1 MB/s; the old 1 MB/s floor killed W8ehWEDx at 0.99 MB/s after 2h11m (2026-12-14)
except Exception as e:
    pb_fs = None
    log(f"WARN pb_fs import failed ({e}); download paths disabled")

# ---------------- bunkr api ----------------

def resolve(server="1.1.1.1"):
    try:
        out = subprocess.run(["dig", "+short", "A", API_HOST, "@" + server],
                             capture_output=True, text=True, timeout=20).stdout
        for line in out.splitlines():
            if re.fullmatch(r"(\d{1,3}\.){3}\d{1,3}", line.strip()):
                return line.strip()
    except Exception:
        pass
    return socket.gethostbyname(API_HOST)

def curl_json(args, timeout=90):
    out = subprocess.run(args, capture_output=True, text=True, timeout=timeout).stdout
    try:
        return json.loads(out)
    except ValueError:
        return {"success": False, "description": out[:300]}

def api_get(ip, path):
    return curl_json(["curl", "-s", "--max-time", "40", "--resolve", f"{API_HOST}:443:{ip}",
                      "-A", UA, "-H", f"token: {TOKEN}", f"https://{API_HOST}/{path}"])

def api_post_json(ip, path, obj):
    return curl_json(["curl", "-s", "--max-time", "40", "--resolve", f"{API_HOST}:443:{ip}",
                      "-A", UA, "-H", f"token: {TOKEN}", "-H", "Content-Type: application/json",
                      "-H", f"Origin: https://{API_HOST}", "-H", f"Referer: https://{API_HOST}/",
                      "-X", "POST", "-d", json.dumps(obj), f"https://{API_HOST}/{path}"])

def node_url(ip):
    r = api_get(ip, "api/node")
    if not r.get("success") or not r.get("url"):
        raise RuntimeError(f"api/node refused: {r.get('description')}")
    return r["url"]

def ensure_album(ip, name):
    # bunkr truncates album names to 70 chars on save: compare/create on the truncated form
    tname = name[:70]
    albs = api_get(ip, "api/albums").get("albums") or []
    for a in albs:
        if a.get("name") in (name, tname):
            return a["id"], a.get("identifier")
    r = api_post_json(ip, "api/albums", {"name": tname})
    if not r.get("success"):
        raise RuntimeError(f"album create failed: {r}")
    for a in (api_get(ip, "api/albums").get("albums") or []):
        if a.get("id") == r["id"]:
            return r["id"], a.get("identifier")
    raise RuntimeError("album created but not listed")

def upload_part(path, original, size, ip, album_id=None):
    """Chunked dropzone upload of a part file. Album membership via albumid field."""
    import requests
    count = max(1, (size + CHUNK - 1) // CHUNK)
    last = ""
    if count == 1:
        # Bunkr's finishchunks rejects a single-chunk handshake (dztotalchunkcount=1)
        # with "Invalid chunks count".  The browser uploads sub-chunk files with a
        # plain POST and passes album membership in the `albumid` request HEADER
        # (a form field is ignored on that path).
        mime = "text/vtt" if original.lower().endswith(".vtt") else "video/mp4"
        blob = open(path, "rb").read()
        for attempt in range(4):
            node = node_url(ip)
            headers = {"token": TOKEN, "Origin": f"https://{API_HOST}",
                       "Referer": f"https://{API_HOST}/", "User-Agent": UA}
            if album_id:
                headers["albumid"] = str(album_id)
            try:
                r = requests.post(node, headers=headers,
                                  files={"files[]": (original, blob, mime)}, timeout=600)
                data = r.json()
                if r.status_code == 200 and data.get("success") and data.get("files"):
                    return data["files"][0].get("url")
                last = f"single: HTTP {r.status_code} {r.text[:160]}"
            except Exception as exc:
                last = f"single: {exc}"
            time.sleep(5 + attempt * 5)
        raise RuntimeError(last or "single-shot upload failed")
    for attempt in range(4):
        node = node_url(ip)
        uid = uuid.uuid4().hex
        headers = {"token": TOKEN, "Origin": f"https://{API_HOST}",
                   "Referer": f"https://{API_HOST}/", "User-Agent": UA}
        ok = True
        with open(path, "rb") as fh:
            for idx in range(count):
                blob = fh.read(CHUNK)
                fields = {"dzuuid": uid, "dzchunkindex": str(idx),
                          "dztotalfilesize": str(size), "dzchunksize": str(CHUNK),
                          "dztotalchunkcount": str(count), "dzchunkbyteoffset": str(idx * CHUNK)}
                if album_id and ALBUM_MODE in ("both", "chunk"):
                    fields["albumid"] = str(album_id)
                for sub in range(5):
                    try:
                        r = requests.post(node, headers=headers, data=fields,
                                          files={"files[]": (original, blob, "video/mp4")},
                                          timeout=300)
                        if r.status_code == 200 and '"success":true' in r.text.replace(" ", ""):
                            break
                        last = f"chunk {idx}: HTTP {r.status_code} {r.text[:160]}"
                    except Exception as exc:
                        last = f"chunk {idx}: {exc}"
                    time.sleep(2 + sub * 3)
                else:
                    ok = False
                    break
                if (idx + 1) % 20 == 0 or idx + 1 == count:
                    log(f"    chunk {idx+1}/{count}")
        if not ok:
            log(f"    part attempt {attempt+1} failed: {last}")
            time.sleep(30)
            continue
        fin = node.rsplit("/api/upload", 1)[0] + "/api/upload/finishchunks"
        fo = {"uuid": uid, "original": original, "type": "video/mp4",
              "age": "null", "filelength": "null"}
        if album_id and ALBUM_MODE in ("both", "finish"):
            fo["albumid"] = album_id
        payload = {"files": [fo]}
        for sub in range(5):
            try:
                r = requests.post(fin, headers={**headers, "Content-Type": "application/json"},
                                  json=payload, timeout=180)
                data = r.json()
                if data.get("success") and data.get("files"):
                    return data["files"][0].get("url")
                last = f"finishchunks: HTTP {r.status_code} {r.text[:200]}"
            except Exception as exc:
                last = f"finishchunks: {exc}"
            log(f"    finish retry in 90s ({last})")
            time.sleep(90)
            node = node_url(ip)
            fin = node.rsplit("/api/upload", 1)[0] + "/api/upload/finishchunks"
    raise RuntimeError(last or "upload failed")

def check_link(url):
    try:
        r = subprocess.run(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "-L",
                            "--max-time", "25", url], capture_output=True, text=True, timeout=35)
        return r.stdout.strip()
    except Exception:
        return "000"

# ---------------- state ----------------

def load_map():
    try:
        return json.load(open(MAPF))
    except Exception:
        return {}

def save_map(m):
    tmp = MAPF + ".partial"
    with open(tmp, "w") as fh:
        json.dump(m, fh, indent=1)
    os.replace(tmp, MAPF)

def event(line):
    with open(EVENTS, "a") as fh:
        fh.write(line + "\n")

# ---------------- pixeldrain source ----------------

def probe(key):
    try:
        r = subprocess.run(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", "10",
                            "-r", "0-1048575", "-L", f"https://pixeldrain.com/api/file/{key}?download"],
                           capture_output=True, text=True, timeout=20)
        return r.stdout.strip()
    except Exception:
        return "000"

def pad_key():
    """zip route needs a second, small file id; the lane uses the smallest manifest file."""
    try:
        import csv as _csv
        r = subprocess.run(["curl", "-s", "--max-time", "60", CSV_URL],
                           capture_output=True, text=True, timeout=90)
        best, bsz = None, None
        for row in _csv.DictReader(io.StringIO(r.stdout)):
            k = row["link"].rstrip("/").rsplit("/", 1)[-1]
            s = int(row["size"])
            if bsz is None or s < bsz:
                best, bsz = k, s
        return best
    except Exception:
        return None

def cleanup(key):
    for f in os.listdir(STAGE):
        if f.startswith(key + "."):
            try:
                os.remove(os.path.join(STAGE, f))
            except OSError:
                pass

# ---------------- per-key processing ----------------

def process(key, size, name, ip, m):
    stem, ext = os.path.splitext(name)
    ext = ext or ".mp4"
    nparts = math.ceil(size / PART)
    prev_ent = m.get(key) or {}
    if prev_ent.get("album_id") and prev_ent.get("album_url"):
        # album already bound in the map (earlier run): reuse it. The api/albums
        # list is truncated for big accounts, so ensure_album's name lookup misses
        # existing albums and the re-create then dies with "Album name already in use".
        album_id = prev_ent["album_id"]
        album_url = prev_ent["album_url"]
        album_ident = album_url.rsplit("/a/", 1)[-1]
    else:
        album_id, album_ident = ensure_album(ip, stem)
        album_url = f"https://bunkr.pk/a/{album_ident}"
    log(f"{key}: album '{stem}' id={album_id} url={album_url}; nparts={nparts} "
        f"size={size/2**30:.2f}GiB disk_free={shutil.disk_usage(STAGE).free/2**30:.1f}GiB")

    ent = m.setdefault(key, {"name": name, "size": size, "album_id": album_id,
                             "album_url": album_url, "parts": []})
    ent["album_id"], ent["album_url"] = album_id, album_url
    save_map(m)  # persist album binding immediately: a crash mid-staging still resumes by reuse

    parts_by_i = {p["i"]: p for p in ent.get("parts", [])}

    def commit_part(i, path, psz, t0):
        oname = f"{stem} - part{i}of{nparts}{ext}"
        url = upload_part(path, oname, psz, ip, album_id)
        code = check_link(url)
        rec = {"i": i, "name": oname, "size": psz, "url": url, "http": code}
        ent["parts"] = [p for p in ent["parts"] if p["i"] != i] + [rec]
        save_map(m)
        dt = max(1e-9, time.time() - t0)
        log(f"  part {i}/{nparts} {psz/1e9:.2f} GB in {dt:.0f}s "
            f"({psz/1e6/dt:.1f} MB/s incl upload) -> {url} http={code}")
        try:
            os.remove(path)
        except OSError:
            pass
        return rec

    def need_part(i):
        p = parts_by_i.get(i)
        return p and p.get("url") and p.get("size") and check_link(p["url"]) == "200"

    def from_reader(reader):
        i = 0; written = 0; cur = 0; fh = None; path = None; t0 = time.time()
        while written < size:
            blk = reader.read(BLK)
            if not blk:
                break
            if fh is None:
                i += 1
                if i > nparts:
                    raise RuntimeError(f"stream overran {nparts} parts")
                path = os.path.join(STAGE, f"{key}.p{i}")
                fh = open(path, "wb")
            fh.write(blk); cur += len(blk); written += len(blk)
            if cur >= PART or written >= size:
                fh.close(); fh = None
                if not need_part(i):
                    commit_part(i, path, cur, t0)
                else:
                    log(f"  part {i}/{nparts} already uploaded, skipping re-upload")
                    os.remove(path)
                cur = 0
                t0 = time.time(); path = None
        if fh is not None:
            fh.close()
        if written != size:
            raise RuntimeError(f"stream short {written}/{size}")

    def from_file(full):
        i = 0
        with open(full, "rb") as src:
            while True:
                i += 1
                if i > nparts:
                    break
                path = os.path.join(STAGE, f"{key}.p{i}")
                cur = 0; t0 = time.time()
                with open(path, "wb") as fh:
                    while cur < PART:
                        blk = src.read(min(BLK, PART - cur))
                        if not blk:
                            break
                        fh.write(blk); cur += len(blk)
                if cur == 0:
                    os.remove(path); break
                if not need_part(i):
                    commit_part(i, path, cur, t0)
                else:
                    log(f"  part {i}/{nparts} already uploaded, skipping re-upload")
                    os.remove(path)
                if cur < PART:      # last partial part
                    break

    code = probe(key)
    locked = code not in ("200", "206")
    routes_env = [r for r in os.environ.get("PBS_ROUTES", "").split(",") if r]
    order = routes_env or (["zip"] if locked else ["mirror", "direct", "zip"])
    log(f"{key}: probe {code} -> order {order}")
    for route in order:
        try:
            t0 = time.time()
            if route == "mirror":
                if size > PART:
                    # mirror connections cap ~4.9 GB and from_reader part boundaries
                    # differ from from_file's exact-PART cuts; multi-part keys must
                    # not mix routes (2026-12-14: kpoqFK1p got a corrupted album).
                    raise RuntimeError(f"mirror capped ~4.9GB/conn; {size/2**30:.1f}GiB needs direct/zip")
                if shutil.disk_usage(STAGE).free < PART + 2 * 1024**3:
                    raise RuntimeError("disk too low for stream split")
                resp = pb_fs.mirror_stream(key, size)
                reader = pb_fs.GuardedReader(resp, resp.iter_content(BLK), "mirror")
                try:
                    from_reader(reader)
                finally:
                    try:
                        resp.close()
                    except Exception:
                        pass
            elif route == "direct":
                full = os.path.join(STAGE, f"{key}.full")
                if shutil.disk_usage(STAGE).free < size + PART + 2 * 1024**3:
                    raise RuntimeError("disk too low for full fetch")
                pb_fs.fetch_parallel(key, size, full, CONNS)
                try:
                    from_file(full)
                finally:
                    try:
                        os.remove(full)
                    except OSError:
                        pass
            elif route == "zip":
                if pb_fs is None:
                    raise RuntimeError("pb_fs unavailable")
                pad = pad_key()
                if not pad:
                    raise RuntimeError("no pad key")
                full = os.path.join(STAGE, f"{key}.full")
                if shutil.disk_usage(STAGE).free < size + PART + 2 * 1024**3:
                    raise RuntimeError("disk too low for zip fetch")
                pb_fs.fetch_zip_to_disk(key, pad, size, full)
                try:
                    from_file(full)
                finally:
                    try:
                        os.remove(full)
                    except OSError:
                        pass
            # success: validate and finalize
            total = sum(p["size"] for p in ent["parts"])
            if len(ent["parts"]) != nparts or total != size:
                raise RuntimeError(f"part accounting wrong: {len(ent['parts'])}/{nparts} "
                                   f"parts, {total}/{size} bytes")
            ent["finished"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            ent["route"] = route
            ent["status"] = "split_uploaded"
            save_map(m)
            event(f"SPL|{key}|{album_url}|{nparts}|{size}|{route}")
            log(f"{key}: DONE via {route} in {time.time()-t0:.0f}s -> {album_url}")
            return True
        except Exception as e:
            log(f"{key}: route {route} failed: {e}")
            cleanup(key)
            time.sleep(10)
    return False

def main():
    lock = open(os.path.join(STAGE, ".lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log("another worker holds the stage lock; exiting")
        return 0
    only = set(x for x in os.environ.get("PBS_ONLY", "").split(",") if x)
    m = load_map()
    ip = resolve()
    log(f"worker up: album_mode={ALBUM_MODE} part={PART/1e9:.2f}GB conns={CONNS} ip={ip}")
    plan = [l.strip() for l in open(PLAN) if l.strip()]
    ok = fail = skip = 0
    for line in plan:
        key, size, name = line.split("|", 2)
        size = int(size)
        if only and key not in only:
            continue
        ent = m.get(key)
        if ent and ent.get("status") == "split_uploaded":
            skip += 1
            continue
        t0 = time.time()
        try:
            good = process(key, size, name, ip, m)
        except Exception as e:
            log(f"{key}: FATAL {e}")
            good = False
        if good:
            ok += 1
        else:
            fail += 1
            event(f"SPLFAIL|{key}|{name}|{size}")
        log(f"progress: ok={ok} fail={fail} skip={skip} of {len(plan)}; "
            f"disk_free={shutil.disk_usage(STAGE).free/2**30:.1f}GiB")
    log(f"worker finished: ok={ok} fail={fail} skip={skip}")
    return 1 if fail else 0

if __name__ == "__main__":
    sys.exit(main())
