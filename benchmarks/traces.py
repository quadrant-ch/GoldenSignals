"""Replay synthetic four-span S3 requests and check local trace queries."""

import argparse
import json
import random
import tempfile
from concurrent.futures import ThreadPoolExecutor
from statistics import median
from time import perf_counter_ns

from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from benchmarks import mixed
from tests.support import local_env, post, server, wait_status


def workload(batches, size, concurrent=False, rich=False):
    if batches < 1 or size < 1 or size % 256:
        raise ValueError("use positive batches and a multiple of 256 spans per batch")
    bodies = mixed.workload(batches, size) if concurrent else {}
    bodies["traces"] = []
    rng = random.Random(42)
    for batch in range(batches):
        req = ExportTraceServiceRequest()
        resource = req.resource_spans.add()
        resource.resource.attributes.add(key="service.name").value.string_value = "storage"
        spans = resource.scope_spans.add().spans
        for j in range(size // 4):
            i = batch * (size // 4) + j
            trace, parent = rng.randbytes(16), rng.randbytes(8)
            start = 1700000000000000000 + i * 1000000
            for k, name in enumerate(("GetObject", "Authorize", "ReadBlock", "Send")):
                span = spans.add(name=name, trace_id=trace, kind=1 if k else 2,
                                 span_id=rng.randbytes(8) if k else parent,
                                 parent_span_id=parent if k else b"",
                                 start_time_unix_nano=start + k * 1000000,
                                 end_time_unix_nano=start + ((k + 1) if k else 8) * 1000000)
                span.attributes.add(key="bucket").value.string_value = f"bucket-{i % 64}"
                if rich:
                    span.flags = 1
                    span.attributes.add(key="request.id").value.string_value = f"req-{4*i+k}"
                    event = span.events.add(name="io", time_unix_nano=span.start_time_unix_nano)
                    event.attributes.add(key="bytes").value.int_value = i + 1
                if k == 2 and i % 32 == 0:
                    span.status.code = 2
                    span.events.add(name="timeout", time_unix_nano=span.end_time_unix_nano)
        bodies["traces"].append(req.SerializeToString())
    return bodies, trace.hex()


def run(directory, data, size, seal_ms=0):
    bodies, target = data
    count = len(bodies["traces"]) * size
    checks = [
        ("count", {}, count),
        ("duration", {"min_duration_ns": 5000000}, count // 4),
        ("bucket", {"where": {"bucket": "bucket-0"}}, count // 64),
        ("name", {"name": "ReadBlock"}, count // 4),
        ("errors", {"status_code": 2}, count // 128),
        ("hit", {"trace_id": target, "limit": 4}, 4),
        ("miss", {"trace_id": "ab" * 16}, 0),
    ]

    def send(signal):
        samples = []
        for body in bodies[signal]:
            begin = perf_counter_ns()
            post(url, "/v1/" + signal, body)
            samples.append(perf_counter_ns() - begin)
        return sorted(samples)

    def measure(filters, expected):
        fields = {"signal": "traces", "limit": 0, **filters}
        begin = perf_counter_ns()
        result = post(url, "/query", fields)
        elapsed = perf_counter_ns() - begin
        if not result["complete"] or result["count"] != expected:
            raise RuntimeError((fields, expected, result))
        if fields["limit"] and [row["traceId"] for row in result["rows"]] != [target] * expected:
            raise RuntimeError(result)
        return elapsed

    env = dict(local_env(), GS_SEAL_MS=str(seal_ms))
    with tempfile.TemporaryDirectory(dir=directory) as root, server(root, env=env) as url:
        with ThreadPoolExecutor(len(bodies)) as pool:
            start = perf_counter_ns()
            samples = dict(zip(bodies, pool.map(send, bodies)))["traces"]
            elapsed = perf_counter_ns() - start
        for signal in bodies:
            status = wait_status(url, lambda s: not s["pending"], logs=signal == "logs",
                                 traces=signal == "traces")
            if signal == "traces":
                trace_bytes = status["bytes"]
            if status["accepted"] != len(bodies[signal]):
                raise RuntimeError(status)
        stats = dict(items_s=round(len(bodies) * count * 1e9 / elapsed),
                     drained_s=round(len(bodies) * count * 1e9 / (perf_counter_ns() - start)),
                     trace_p95_ns=samples[(95 * len(samples) - 1) // 100],
                     trace_bytes=trace_bytes, peak_kib=status["peak_kib"],
                     cpu_seconds=status["cpu_seconds"])
        for signal in bodies:
            mixed.query(url, {"signal": signal}, count)
        for name, filters, expected in checks:
            stats[name + "_ns"] = median(measure(filters, expected) for _ in range(5))
        return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory")
    parser.add_argument("--batches", type=int, default=32)
    parser.add_argument("--size", type=int, default=1024)
    parser.add_argument("--rich", action="store_true", help="unique attributes and events on every span")
    parser.add_argument("--mixed", action="store_true")
    parser.add_argument("--seal-ms", type=int, default=0)
    parser.add_argument("--rounds", type=int, default=6)
    args = parser.parse_args()
    data = workload(args.batches, args.size, args.mixed, args.rich)
    for _ in range(args.rounds):
        print(json.dumps(run(args.directory, data, args.size, args.seal_ms)), flush=True)
