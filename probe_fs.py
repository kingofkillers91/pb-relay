#!/usr/bin/env python3
"""Timing probe for the filester multipart POST."""
import http.client
import json
import os
import sys
import time
import uuid

SIZE = int(sys.argv[1]) if len(sys.argv) > 1 else 600_000_000
API = "https://u1.filester.me/api/v1/upload"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36"


class Gen:
    def __init__(self, total):
        self.left = total

    def read(self, n=-1):
        if self.left <= 0:
            return b""
        n = min(n, self.left, 1 << 20)
        self.left -= n
        return os.urandom(n)


def main():
    boundary = "----pbfs" + uuid.uuid4().hex
    head = (f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="file"; filename="probe.bin"\r\n'
            "Content-Type: application/octet-stream\r\n\r\n").encode()
    tail = f"\r\n--{boundary}--\r\n".encode()
    total = len(head) + SIZE + len(tail)

    conn = http.client.HTTPSConnection("u1.filester.me", 443, timeout=420)
    t0 = time.time()
    conn.putrequest("POST", "/api/v1/upload")
    conn.putheader("Content-Type", f"multipart/form-data; boundary={boundary}")
    conn.putheader("Content-Length", str(total))
    conn.putheader("User-Agent", UA)
    conn.endheaders()
    t1 = time.time()
    conn.send(head)
    src = Gen(SIZE)
    sent = 0
    while True:
        chunk = src.read(1 << 20)
        if not chunk:
            break
        conn.send(chunk)
        sent += len(chunk)
    conn.send(tail)
    t2 = time.time()
    print(f"connect {t1-t0:.1f}s  send {t2-t1:.1f}s  ({SIZE/1e6/(t2-t1):.1f} MB/s)", flush=True)
    try:
        resp = conn.getresponse()
        body = resp.read()
        t3 = time.time()
        print(f"response {t3-t2:.1f}s  status {resp.status}", flush=True)
        print(body[:200])
    except Exception as exc:
        t3 = time.time()
        print(f"EXC after {t3-t2:.1f}s waiting: {type(exc).__name__}: {exc}", flush=True)
    finally:
        conn.close()


main()
