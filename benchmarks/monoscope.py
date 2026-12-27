"""Compare mixed OTLP/gRPC exports on two disposable loopback deployments."""

import argparse
import json
import os
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from urllib.request import urlopen
from uuid import UUID

import grpc

from benchmarks.compare import ExportMetricsServiceRequest
from benchmarks.logs import ExportLogsServiceRequest
from benchmarks.traces import ExportTraceServiceRequest, workload
from tests.support import post

SERVICES = {
    "metrics": ("metrics", "Metrics", ExportMetricsServiceRequest),
    "logs": ("logs", "Logs", ExportLogsServiceRequest),
    "traces": ("trace", "Trace", ExportTraceServiceRequest),
}
EPOCH = 1700000000000000000


def inputs(batches, size, tag):
    bodies, target = workload(batches, size, True)
    start = time.time_ns() - 1800 * 10**9
    prefix = bytes([tag])
    for signal, exports in bodies.items():
        for i, body in enumerate(exports):
            req = SERVICES[signal][2].FromString(body)
            resource = getattr(req, "resource_" + ("spans" if signal == "traces" else signal))[0]
            resource.resource.attributes[0].value.string_value = f"storage{tag}"
            if signal == "traces":
                for span in resource.scope_spans[0].spans:
                    span.trace_id = prefix + span.trace_id[1:]
                    span.span_id = prefix + span.span_id[1:]
                    if span.parent_span_id:
                        span.parent_span_id = prefix + span.parent_span_id[1:]
                    span.start_time_unix_nano += start - EPOCH
                    span.end_time_unix_nano += start - EPOCH
                    for event in span.events:
                        event.time_unix_nano += start - EPOCH
            elif signal == "logs":
                for log in resource.scope_logs[0].log_records:
                    log.time_unix_nano += start - EPOCH
            else:
                for metric in resource.scope_metrics[0].metrics:
                    for point in getattr(metric, metric.WhichOneof("data")).data_points:
                        point.time_unix_nano = start + (point.time_unix_nano - EPOCH) // 10
            exports[i] = req.SerializeToString()
    return bodies, f"{tag:02x}" + target[2:]


def send(bodies, port, metadata, size):
    ready = threading.Barrier(4, timeout=15)

    def writer(signal, channel):
        package, service, _ = SERVICES[signal]
        path = f"/opentelemetry.proto.collector.{package}.v1.{service}Service/Export"
        rpc = channel.unary_unary(path)
        grpc.channel_ready_future(channel).result(timeout=10)
        samples = []
        ready.wait()
        for body in bodies[signal]:
            start = time.perf_counter_ns()
            reply = rpc(body, metadata=metadata, timeout=25)
            samples.append(time.perf_counter_ns() - start)
            if reply:
                raise RuntimeError(f"Inspect nonempty OTLP response for {signal}: {reply[:100]!r}")
        return samples

    with ExitStack() as stack, ThreadPoolExecutor(3) as pool:
        jobs = []
        for signal in bodies:
            channel = stack.enter_context(grpc.insecure_channel(f"127.0.0.1:{port}"))
            jobs.append(pool.submit(writer, signal, channel))
        start = time.perf_counter_ns()
        ready.wait()
        samples = [job.result() for job in jobs]
        elapsed = time.perf_counter_ns() - start
    times = sorted(t for group in samples for t in group)
    return {"items_s": round(len(times) * size * 1e9 / elapsed),
            "batch_p95_ns": times[(95 * len(times) - 1) // 100]}


def published(url):
    for _ in range(500):
        for path in ("", "/logs", "/traces"):
            with urlopen(url + "/status" + path, timeout=5) as response:
                status = json.load(response)
            if status["pending"] or status["published"] != status["last"]:
                break
        else:
            return
        time.sleep(0.02)
    raise RuntimeError("GoldenSignals has not published all segments. Check S3 settings.")


def queries(connection, project, url, target, count, backend):
    # Both IDs are typed or generated locally. Use simple SQL for PGWire compatibility.
    span = " AND kind<>'log'"
    tests = [
        ("metrics", "metrics", {}, "", count),
        ("logs", "logs", {}, " AND kind='log'", count),
        ("spans", "traces", {}, span, count),
        ("trace", "traces", {"trace_id": target}, span + f" AND context___trace_id='{target}'", 4),
        ("errors", "traces", {"status_code": 2}, span + " AND status_code='ERROR'", count // 128),
        ("name", "traces", {"name": "ReadBlock"}, span + " AND name='ReadBlock'", count // 4),
    ]
    result = {}
    for name, signal, fields, where, expected in tests:
        table = "otel_metrics" if signal == "metrics" else "otel_logs_and_spans"
        sql = f"SELECT count(*) FROM {table} WHERE project_id='{project}'{where}"
        samples = []
        for _ in range(6):
            start = time.perf_counter_ns()
            if backend == "monoscope":
                value = connection.execute(sql).fetchone()[0]
            else:
                reply = post(url, "/query", dict(signal=signal, limit=0, **fields))
                if not reply["complete"]:
                    raise RuntimeError(reply)
                value = reply["count"]
            samples.append(time.perf_counter_ns() - start)
            if value != expected:
                raise RuntimeError((backend, name, value, expected))
        result[name + "_ns"] = statistics.median(samples[1:])
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=UUID, required=True)
    parser.add_argument("--gs-grpc", type=int, default=4317)
    parser.add_argument("--gs-http", type=int, default=4318)
    parser.add_argument("--mono-grpc", type=int, required=True)
    parser.add_argument("--tf-port", type=int, default=12345)
    parser.add_argument("--query-only", action="store_true", help="reuse the completed corpus")
    args = parser.parse_args()
    if args.gs_grpc == args.mono_grpc:
        parser.error("the gRPC listeners must use distinct ports")
    import psycopg

    url = f"http://127.0.0.1:{args.gs_http}"
    order = ["monoscope", "goldensignals"]
    with psycopg.connect(host="127.0.0.1", port=args.tf_port, autocommit=True,
                         sslmode="disable", prepare_threshold=None) as connection:
        if args.query_only:
            count = 98560
            _, target = inputs(16, 1024, 7)
        else:
            count = 0
            endpoints = {
                "monoscope": (args.mono_grpc, [("x-api-key", os.environ["MONOSCOPE_INGEST_KEY"])]),
                "goldensignals": (args.gs_grpc, []),
            }
        for tag in range(2 if args.query_only else 1, 8):
            if not args.query_only:
                batches, size = (1, 256) if tag == 1 else (16, 1024)
                bodies, target = inputs(batches, size, tag)
                count += batches * size
            for backend in order:
                row = {"backend": backend, "per_signal": count}
                if not args.query_only:
                    row.update(send(bodies, *endpoints[backend], size))
                    if backend == "goldensignals":
                        published(url)
                    if tag == 1:
                        continue
                row.update(queries(connection, args.project, url, target, count, backend))
                print(json.dumps(row), flush=True)
            if tag != 1:
                order.reverse()


if __name__ == "__main__":
    main()
