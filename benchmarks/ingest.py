"""Time durable exports over independent, persistent OTLP connections."""

import argparse
import gzip
import http.client
import json
import math
import socket
import statistics
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path
from threading import Barrier
from urllib.parse import urlsplit

from google.protobuf.json_format import MessageToJson

from benchmarks.compare import ExportMetricsServiceRequest, workload
from tests.support import local_env, post, server_process, wait_status

METHOD = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export"


def encode(binary, transport, compressed):
    if transport == "json":
        binary = MessageToJson(
            ExportMetricsServiceRequest.FromString(binary),
            indent=None, use_integers_for_enums=True,
        ).encode()
    if compressed and transport != "grpc":
        return gzip.compress(binary, compresslevel=6, mtime=0)
    return binary


def sender(stack, url, port, transport, compressed, token=None):
    if transport == "grpc":
        import grpc

        channel = stack.enter_context(grpc.insecure_channel(
            f"127.0.0.1:{port}", options=(("grpc.use_local_subchannel_pool", 1),),
        ))
        grpc.channel_ready_future(channel).result(timeout=5)
        export = channel.unary_unary(METHOD)
        compression = grpc.Compression.Gzip if compressed else grpc.Compression.NoCompression

        metadata = (("authorization", "Bearer " + token),) if token else ()

        def send(body):
            if export(body, timeout=10, compression=compression, metadata=metadata) != b"":
                raise RuntimeError("unexpected gRPC response")
    else:
        conn = http.client.HTTPConnection(urlsplit(url).netloc, timeout=10)
        stack.callback(conn.close)
        headers = {"Content-Type": "application/json" if transport == "json" else "application/x-protobuf"}
        if token:
            headers["Authorization"] = "Bearer " + token
        if compressed:
            headers["Content-Encoding"] = "gzip"

        def send(body):
            conn.request("POST", "/v1/metrics", body, headers)
            response = conn.getresponse()
            data = response.read()
            if response.status != 200 or data != (b"{}" if transport == "json" else b""):
                raise RuntimeError((response.status, data))
    return send


def token_files(root):
    env = {}
    for role in ("INGEST", "QUERY"):
        path = Path(root) / role
        path.write_text(role[0]*32)
        env[f"GS_{role}_TOKEN_FILE"] = str(path)
    return env


@contextmanager
def receiver(directory, transport, auth=False):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1] if transport == "grpc" else 0
    env = dict(local_env(), GS_GRPC_PORT=str(port))
    with tempfile.TemporaryDirectory(dir=directory) as root:
        if auth:
            env.update(token_files(root))
        with server_process(Path(root) / "store", env=env) as (url, process):
            yield url, port, process


def run(transport, compressed, clients, batches, points, directory=None, auth=False):
    ingest = "I"*32 if auth else None
    query = "Q"*32 if auth else None
    bodies = [encode(workload(i, points, True), transport, compressed)
              for i in range(clients * batches)]
    with (receiver(directory, transport, auth) as (url, port, _),
          ExitStack() as stack, ThreadPoolExecutor(clients) as pool):
        senders = [sender(stack, url, port, transport, compressed, ingest) for _ in range(clients)]
        for send in senders:
            send(encode(b"", transport, compressed))
        before = wait_status(url, lambda s: True, query)
        ready = Barrier(clients + 1, timeout=10)

        def worker(index):
            send = senders[index]
            times = []
            ready.wait()
            for i in range(index, len(bodies), clients):
                start = time.perf_counter_ns()
                send(bodies[i])
                times.append(time.perf_counter_ns() - start)
            return times

        jobs = [pool.submit(worker, i) for i in range(clients)]
        start = time.perf_counter_ns()
        ready.wait()
        times = sorted(t for job in jobs for t in job.result())
        elapsed = time.perf_counter_ns() - start
        status = wait_status(url, lambda s: not s["pending"], query)
        count = len(bodies) * points
        result = post(url, "/query", {"limit": 0}, query)
        if not result["complete"] or result["count"] != count or status["accepted"] != len(bodies):
            raise RuntimeError((result, status))
        return dict(transport=transport, auth=auth, gzip=compressed, clients=clients,
                    points=count, points_per_second=round(count * 1e9 / elapsed),
                    median_ms=statistics.median(times) / 1e6,
                    p95_ms=times[math.ceil(.95 * len(times))-1] / 1e6,
                    cpu_ns_per_point=round((status["cpu_seconds"]-before["cpu_seconds"]) * 1e9/count),
                    peak_kib=status["peak_kib"], commits=status["commits"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--auth", action="store_true", help="enable bearer authentication")
    parser.add_argument("--transport", choices=("json", "protobuf", "grpc"))
    parser.add_argument("--directory", help="parent of a fresh temporary storage directory")
    parser.add_argument("--clients", type=int, default=1)
    parser.add_argument("--batches", type=int, default=16)
    parser.add_argument("--points", type=int, default=1024)
    args = parser.parse_args()
    if min(args.clients, args.batches, args.points) < 1:
        parser.error("clients, batches and points must be positive")
    if args.clients > 8 and args.transport in (None, "grpc"):
        parser.error("gRPC supports at most eight simultaneous connections")
    for transport in ([args.transport] if args.transport else ("protobuf", "json", "grpc")):
        for compressed in (False, True):
            print(json.dumps(run(transport, compressed, args.clients, args.batches, args.points,
                                 args.directory, args.auth)), flush=True)
