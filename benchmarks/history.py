"""Replay mixed OTLP under reads, then measure request and byte costs after recovery."""

import argparse
import json
import random
import statistics
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from time import perf_counter, sleep

from benchmarks.traces import workload
from tests.support import local_env, post, server, server_process, wait_status


@contextmanager
def bucket(delay=0):
    """A loopback object fixture. Count payload bytes independently of the engine."""
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        disable_nagle_algorithm = True

        def reply(self, code, data=b"", region=None):
            self.send_response(code)
            if region:
                self.send_header("Content-Range", region)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_PUT(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            if self.path in self.server.fail_put:
                self.reply(503)
                return
            self.server.objects[self.path] = data
            self.reply(200)

        def do_GET(self):
            if delay:
                sleep(delay / 1000)
            data = self.server.objects.get(self.path)
            if data is None:
                self.reply(404)
                return
            region = None
            if "Range" in self.headers and not self.server.ignore:
                start, end = map(int, self.headers["Range"].removeprefix("bytes=").split("-"))
                if not 0 <= start <= end < len(data):
                    self.reply(416)
                    return
                region = f"bytes {start}-{end}/{len(data)}"
                data = data[start:end+1]
            self.server.reads.append((self.path, len(data), region))
            self.reply(206 if region else 200, data)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as http:
        http.fail_put = set()
        http.objects, http.reads, http.ignore = {}, [], False
        thread = threading.Thread(target=http.serve_forever, args=(0.02,))
        thread.start()
        try:
            yield http, dict(local_env(), GS_S3_URL=f"http://127.0.0.1:{http.server_port}/bucket/run",
                             AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test")
        finally:
            http.shutdown()
            thread.join()


def run(data, directory, repeats, delay, seal_ms, probe=False):
    bodies, target = data
    total = len(bodies["traces"]) * 1024 * repeats
    done = threading.Event()
    result = {"items": 3 * total}

    def send(signal):
        samples = []
        for _ in range(repeats):
            for body in bodies[signal]:
                start = perf_counter()
                post(url, "/v1/" + signal, body)
                samples.append(perf_counter() - start)
        return samples

    def reader():
        seen = dict.fromkeys(bodies, 0)
        scans = 0
        while not done.wait(0.02):
            if probe and scans % 4 == 3:
                reply = post(url, "/query", {"signal": "logs", "limit": 0, "trace_id": "ab" * 16})
                if not reply["complete"] or reply["count"]:
                    raise RuntimeError(reply)
                scans += 1
                continue
            signal = tuple(bodies)[scans % 3]
            reply = post(url, "/query", {"signal": signal, "limit": 0})
            if not reply["complete"] or not seen[signal] <= reply["count"] <= total:
                raise RuntimeError(reply)
            seen[signal] = reply["count"]
            scans += 1
        return scans

    with bucket(delay) as (http, env):
        env["GS_SEAL_MS"] = str(seal_ms)
        if probe:
            env["GS_LOGS_LOCAL_SECONDS"] = "0"
        with tempfile.TemporaryDirectory(dir=directory) as root, server(root, env=env) as url:
            with ThreadPoolExecutor(4) as pool:
                start = perf_counter()
                writers = [pool.submit(send, k) for k in bodies]
                scan = pool.submit(reader)
                try:
                    samples = [f.result() for f in writers]
                    result["items_s"] = round(3 * total / (perf_counter() - start))
                finally:
                    done.set()
                result["scans"] = scan.result()
            ordered = sorted(v for group in samples for v in group)
            result["p95_ns"] = round(ordered[(95 * len(ordered) - 1) // 100] * 1e9)
            for k in bodies:
                status = wait_status(url, lambda s: not s["pending"] and s["last"] == s["published"],
                                     logs=k == "logs", traces=k == "traces")
                if status["accepted"] != len(bodies[k]) * repeats:
                    raise RuntimeError(status)
            result["published_s"] = round(3 * total / (perf_counter() - start))
            result.update(peak_kib=status["peak_kib"], objects=len(http.objects),
                          storage_bytes=sum(map(len, http.objects.values())))
        start = perf_counter()
        with tempfile.TemporaryDirectory(dir=directory) as root, server_process(root, env=env) as (url, proc):
            result["restore_ns"] = round((perf_counter() - start) * 1e9)
            # Sample the replacement server before queries allocate scan buffers.
            status = Path(f"/proc/{proc.pid}/smaps_rollup")
            if status.exists():
                for line in status.read_text().splitlines():
                    if line.startswith("Rss:"):
                        result["resident_kib"] = int(line.split()[1])
            for k in bodies:
                r = post(url, "/query", {"signal": k, "limit": 0})
                if not r["complete"] or r["count"] != total:
                    raise RuntimeError(r)
            for name, fields, expected in [
                ("trace", {"trace_id": target}, 4 * repeats),
                ("correlate", {"signal": "logs", "trace_id": random.Random(42).randbytes(16).hex()}, repeats),
                ("miss", {"trace_id": "ab" * 16}, 0),
                ("errors", {"status_code": 2}, total // 128),
                ("duration", {"min_duration_ns": 5000000}, total // 4),
                ("severity", {"signal": "logs", "min_severity": 17}, total // 128),
            ]:
                times, reads, sizes = [], [], []
                for _ in range(5):
                    http.reads.clear()
                    start = perf_counter()
                    r = post(url, "/query", {"signal": "traces", "limit": 0, **fields})
                    times.append(round((perf_counter() - start) * 1e9))
                    if not r["complete"] or r["count"] != expected:
                        raise RuntimeError((name, expected, r))
                    reads.append(len(http.reads))
                    sizes.append(sum(n for _, n, _ in http.reads))
                for key, values in [("ns", times), ("gets", reads), ("bytes", sizes)]:
                    result[name + "_" + key] = statistics.median(values)
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--batches", type=int, default=64)
    p.add_argument("--repeats", type=int, default=1)
    p.add_argument("--delay-ms", type=float, default=0)
    p.add_argument("--seal-ms", type=int, default=100)
    p.add_argument("--directory")
    p.add_argument("--probe", action="store_true", help="evict published logs and probe absent trace IDs during ingestion")
    args = p.parse_args()
    if min(args.repeats, args.batches) < 1 or args.delay_ms < 0:
        p.error("use positive batches and repeats and nonnegative delay")
    data = workload(args.batches, 1024, True)
    print(json.dumps(run(data, args.directory, args.repeats, args.delay_ms, args.seal_ms, args.probe)))
