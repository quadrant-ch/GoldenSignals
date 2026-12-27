"""Isolate receiver CPU, warm catalog restart and repeated S3 reads."""
import argparse
import json
import os
import tempfile
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from time import perf_counter_ns

from benchmarks.compare import workload
from benchmarks.ingest import receiver, sender
from benchmarks.paths import query
from tests.support import local_env, post, server, wait_status


def receiver_cpu(directory, transport, calls, auth):
    # Empty exports exercise parsing and authentication without disk sync.
    with receiver(directory, transport, auth) as (url, port, _), ExitStack() as stack:
        send = sender(stack, url, port, transport, False, "I"*32 if auth else None)
        token = "Q"*32 if auth else None
        for _ in range(20):
            send(b"")
        before = wait_status(url, lambda s: True, token)
        for _ in range(calls):
            send(b"")
        after = wait_status(url, lambda s: True, token)
        if after["accepted"] or after["bytes"]:
            raise RuntimeError(after)
        return round(1e9 * (after["cpu_seconds"] - before["cpu_seconds"]) / calls)


def seed(root, segments):
    with server(root, env=dict(local_env(), GS_SEAL_MS="0")) as url:
        post(url, "/v1/metrics", workload(0, 64, False))
        wait_status(url, lambda s: not s["pending"])
        query(url, 64)
    # Reuse one immutable payload to isolate catalog cost from data size.
    manifest = json.loads((root / "1.json").read_bytes())
    for i in range(2, segments + 1):
        manifest["id"] = i
        (root / f"{i}.json").write_text(json.dumps(manifest, separators=(",", ":")))
        os.link(root / "1.seg", root / f"{i}.seg")


def restart(root, segments):
    start = perf_counter_ns()
    with server(root) as url:
        elapsed = perf_counter_ns() - start
        query(url, segments * 64)
        return elapsed


@contextmanager
def remote_store(root, segments):
    seed(root, segments)
    body = (root / "1.seg").read_bytes()
    for path in root.glob("*.seg"):
        path.unlink()

    # Keep-alive and connection counts are explicit here. The full outage
    # benchmark uses a separate S3 emulator for write and recovery semantics.
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        disable_nagle_algorithm = True

        def setup(self):
            super().setup()
            self.server.connections += 1

        def do_GET(self):
            if not self.path.endswith(".seg"):
                self.send_error(404)
                return
            self.server.reads += 1
            if self.server.stall:
                self.server.stall.wait(8)
                self.close_connection = True
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as http:
        http.connections = http.reads = 0
        http.stall = None
        thread = Thread(target=http.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            endpoint = f"http://127.0.0.1:{http.server_port}/metrics/data"
            (root / "mode").write_text(endpoint)
            for signal in ("logs", "traces", "profiles"):
                store = root / signal
                if store.exists():
                    (store / "mode").write_text(f"{signal}:{endpoint}/{signal}")
                    (store / "published").write_text("0")
                    (store / "floor").write_text("0")
            (root / "published").write_text(str(segments))
            (root / "floor").write_text("0")
            env = dict(local_env(), GS_S3_URL=endpoint, AWS_ACCESS_KEY_ID="test",
                       AWS_SECRET_ACCESS_KEY="test")
            yield env, http
        finally:
            http.shutdown()
            thread.join()


def remote(root, segments):
    with remote_store(root, segments) as (env, http):
        with server(root, env=env) as url:
            elapsed = query(url, segments * 64)
            if http.reads != segments:
                raise RuntimeError(http.reads)
            return dict(remote_ns=round(elapsed * 1e6), connections=http.connections)


def run(directory, segments, calls):
    with tempfile.TemporaryDirectory(dir=directory) as tmp:
        root = Path(tmp)
        seed(root, segments)
        result = {"restart_ns": restart(root, segments)}
        result.update(remote(root / "remote", min(segments, 256)))
        for transport in ("protobuf", "grpc"):
            for auth in (False, True):
                key = transport + ("_auth" if auth else "_open") + "_cpu_ns"
                result[key] = receiver_cpu(directory, transport, calls, auth)
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory")
    parser.add_argument("--segments", type=int, default=4096)
    parser.add_argument("--calls", type=int, default=2000)
    args = parser.parse_args()
    if min(args.segments, args.calls) < 1:
        parser.error("segments and calls must be positive")
    print(json.dumps(run(args.directory, args.segments, args.calls)))
