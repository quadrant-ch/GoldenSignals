"""Replay identical metric batches through both complete storage paths."""

import argparse
import json
import math
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
    ExportMetricsServiceRequest,
)

from tests.support import FORMATS, post, s3, server, wait_status

clock = time.perf_counter


def workload(batch, count, turnover):
    req = ExportMetricsServiceRequest()
    resource = req.resource_metrics.add()
    resource.resource.attributes.add(key="service.name").value.string_value = "storage"
    metrics = resource.scope_metrics.add().metrics
    total = metrics.add(name="storage.requests").sum
    total.is_monotonic = True
    total.aggregation_temporality = 2
    space = metrics.add(name="storage.bytes").gauge
    latency = metrics.add(name="storage.duration", unit="s").histogram
    latency.aggregation_temporality = 1
    for i in range(count):
        index = batch * count + i
        stamp = 1700000000000000000 + (index // 64) * 10000000000
        op = ["GET", "PUT", "HEAD", "LIST"][index % 4]
        if i % 16 == 15:
            point = latency.data_points.add(
                time_unix_nano=stamp,
                count=10,
                sum=0.16,
                explicit_bounds=[0.01, 0.1],
                bucket_counts=[7, 3, 0],
            )
        elif i % 3 == 0:
            point = space.data_points.add(time_unix_nano=stamp, as_int=1000000 + index)
        else:
            point = total.data_points.add(time_unix_nano=stamp, as_int=index // 64 + 1)
        point.attributes.add(key="operation").value.string_value = op
        point.attributes.add(
            key="bucket"
        ).value.string_value = f"bucket-{index if turnover else index % 64}"
        if turnover:
            point.attributes.add(
                key="instance"
            ).value.string_value = f"worker-{index // 32}"
    return req.SerializeToString()


def checked_query(url, name=None, expected=None):
    query = {"limit": 0}
    if name:
        query["name"] = name
    start = clock()
    result = post(url, "/query", query)
    elapsed = 1000 * (clock() - start)
    if not result["complete"] or (expected is not None and result["count"] != expected):
        raise RuntimeError(result)
    return elapsed


def run(fmt, payloads, points, env, client, rate):
    acks = []
    scans = []
    count = len(payloads) * points
    with (
        tempfile.TemporaryDirectory() as d,
        server(d, fmt, env) as url,
        ThreadPoolExecutor(1) as worker,
    ):
        start = clock()
        for i, body in enumerate(payloads):
            if rate:
                time.sleep(max(0, start + i * points / rate - clock()))
            if i:
                scans.append(worker.submit(checked_query, url, "storage.requests"))
            t = clock()
            post(url, "/v1/metrics", body)
            acks.append(1000 * (clock() - t))
        ack_time = clock() - start
        status = wait_status(url, lambda s: s["published"] == s["last"] and not s["pending"])
        publish_time = clock() - start
        concurrent = [f.result() for f in scans]
        local = checked_query(url, expected=count)
        files = list(Path(d).iterdir())
        size = sum(p.stat().st_size for p in files)
        allocated = sum(p.stat().st_blocks * 512 for p in files)
        metadata = sum(p.stat().st_size for p in files if p.suffix != ".seg")
    with tempfile.TemporaryDirectory() as fresh:
        t = clock()
        with server(fresh, fmt, env) as url:
            recovery = 1000 * (clock() - t)
            cold = checked_query(url, expected=count)
    prefix = env["GS_S3_URL"].split("/metrics/")[1]
    objects = client.list_objects_v2(Bucket="metrics", Prefix=prefix + "/")["Contents"]
    if len(objects) != 2 * status["last"] + 1:
        raise RuntimeError("publication count mismatch")

    def p95(times):
        return round(sorted(times)[math.ceil(0.95 * len(times)) - 1], 3)

    return {
        "format": fmt,
        "points": count,
        "segments": status["last"],
        "requested_rate": rate,
        "input_bytes": sum(map(len, payloads)),
        "local_bytes": size,
        "allocated_bytes": allocated,
        "metadata_bytes": metadata,
        "s3_bytes": sum(o["Size"] for o in objects),
        "bytes_per_point": round(size / count, 3),
        "ack_points_s": round(count / ack_time),
        "published_points_s": round(count / publish_time),
        "ack_p95_ms": p95(acks),
        "scan_under_load_p95_ms": p95(concurrent),
        "peak_kib": status["peak_kib"],
        "cpu_seconds": status["cpu_seconds"],
        "local_scan_ms": round(local, 3),
        "fresh_start_ms": round(recovery, 3),
        "remote_scan_ms": round(cold, 3),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--batches", type=int, default=8)
    parser.add_argument("--points", type=int, default=1024)
    parser.add_argument(
        "--rate", type=int, default=10000, help="points per second, 0 for maximum"
    )
    args = parser.parse_args()
    if not (
        2 <= args.batches <= 499
        and args.points >= 1
        and args.rounds >= 1
        and args.rate >= 0
    ):
        parser.error(
            "need 2..499 batches, positive points and rounds, nonnegative rate"
        )
    with s3() as (env, client):
        for turnover in (False, True):
            payloads = [workload(i, args.points, turnover) for i in range(args.batches)]
            for r in range(args.rounds):
                for fmt in (FORMATS if r % 2 == 0 else reversed(FORMATS)):
                    path = f"{env['GS_S3_URL']}/{int(turnover)}/{r:04}/{fmt[0]}"
                    record = run(
                        fmt,
                        payloads,
                        args.points,
                        dict(env, GS_S3_URL=path),
                        client,
                        args.rate,
                    )
                    print(
                        json.dumps(
                            dict(
                                record,
                                workload="turnover" if turnover else "stable",
                                round=r + 1,
                            )
                        ),
                        flush=True,
                    )


if __name__ == "__main__":
    main()
