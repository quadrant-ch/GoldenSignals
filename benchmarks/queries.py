"""Measure warm local HTTP queries on sealed synthetic metrics."""

import argparse
import json
import math
import statistics
import tempfile
import time

from benchmarks.compare import ExportMetricsServiceRequest, workload
from tests.support import local_env, post, server, wait_status


def payload(index, batches, mode):
    if mode != "repeat" or index < batches // 2:
        return workload(index, 1024, mode != "stable")
    # Revisit each series after half the run, at one request per second.
    gap = batches // 2 * 16 * 10
    req = ExportMetricsServiceRequest.FromString(workload(index - batches // 2, 1024, True))
    for metric in req.resource_metrics[0].scope_metrics[0].metrics:
        for point in getattr(metric, metric.WhichOneof("data")).data_points:
            point.time_unix_nano += gap * 10**9
            if metric.name == "storage.requests":
                point.as_int += gap
    return req.SerializeToString()


def run(batches, repeats, mode):
    inputs = [payload(i, batches, mode) for i in range(batches)]
    with tempfile.TemporaryDirectory() as directory, server(
        directory, env=dict(local_env(), GS_SEAL_MS="250")
    ) as url:
        acks = []
        for body in inputs:
            start = time.perf_counter_ns()
            post(url, "/v1/metrics", body)
            acks.append((time.perf_counter_ns() - start) / 1e6)
        status = wait_status(url, lambda s: not s["pending"])
        matches = {"stable": batches * 6, "turnover": 1, "repeat": 2}
        cases = {
            "count": ({"limit": 0}, 1024),
            "filtered_count": ({"name": "storage.requests", "limit": 0}, 640),
            "discovery": ({"op": "metrics"}, 1024),
            "sum": ({"name": "storage.bytes", "op": "sum", "group_by": "operation"}, 320),
            "rate": ({"name": "storage.requests", "op": "rate", "group_by": "operation"}, 640),
            "p99": ({"name": "storage.duration", "op": "p99", "group_by": "operation"}, 64),
            "selective": ({"name": "storage.bytes", "where": {"bucket": "bucket-0"}, "limit": 0}, None),
            "buckets": ({"name": "storage.bytes", "op": "max", "group_by": "bucket", "limit": 10}, 320),
        }
        results = {}
        for key, (query, per_batch) in cases.items():
            expected = matches[mode] if key == "selective" else batches * per_batch
            timings = []
            for _ in range(repeats + 1):
                start = time.perf_counter_ns()
                result = post(url, "/query", query)
                timings.append((time.perf_counter_ns() - start) / 1e6)
                if not result["complete"] or result["count"] != expected:
                    raise RuntimeError(result)
                rows = result["rows"]
                if key == "rate" and mode == "repeat":
                    if not math.isclose(sum(r["value"] for r in rows), batches * 320):
                        raise RuntimeError(result)
                if key == "p99" and (not rows or not math.isclose(rows[0]["value"], 0.097)):
                    raise RuntimeError(result)
            results[key] = round(statistics.median(timings[1:]), 3)
        return dict(
            mode=mode, points=batches * 1024, segments=status["last"],
            median_ms=results, median_ack_ms=statistics.median(acks),
            disk_bytes=status["bytes"], peak_kib=wait_status(url, lambda s: True)["peak_kib"],
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batches", type=int, default=32)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--mode", choices=("stable", "turnover", "repeat"))
    args = parser.parse_args()
    if args.batches < 1 or args.repeats < 1:
        parser.error("batches and repeats must be positive")
    if args.mode in (None, "repeat") and args.batches % 2:
        parser.error("repeat requires an even number of batches")
    for mode in ([args.mode] if args.mode else ("stable", "turnover", "repeat")):
        print(json.dumps(run(args.batches, args.repeats, mode)), flush=True)
