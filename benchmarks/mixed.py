"""Replay concurrent high-cardinality metrics and logs into a local store."""

import argparse
import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
from statistics import median
from threading import Event
from time import perf_counter_ns, sleep
from urllib.error import HTTPError

from benchmarks import compare, logs
from tests.support import local_env, post, server, wait_status


def workload(batches, size):
    return {"metrics": [compare.workload(i, size, True) for i in range(batches)],
            "logs": logs.workload(batches, size, unique=True)}


def query(url, fields, expected):
    start = perf_counter_ns()
    result = post(url, "/query", dict(limit=0, **fields))
    elapsed = perf_counter_ns() - start
    if not result["complete"] or result["count"] != expected:
        raise RuntimeError((fields, expected, result))
    return elapsed


def run(directory, bodies, size, seal_ms=0):
    count = len(bodies["logs"]) * size
    checks = {
        "metrics": ({}, count),
        "duration": ({"name": "storage.duration"}, count // 16),
        "metric_id": ({"where": {"bucket": f"bucket-{count-1}"}}, 1),
        "logs": ({"signal": "logs"}, count),
        "request_id": ({"signal": "logs", "where": {"request.id": f"req-{count-1}"}}, 1),
        "bucket": ({"signal": "logs", "where": {"bucket": "bucket-0"}}, count // 64),
        "resource": ({"signal": "logs", "where": {"resource.service.name": "storage"}}, count),
        "errors": ({"signal": "logs", "min_severity": 17, "contains": "timeout",
                    "where": {"bucket": "bucket-0"}}, count // 128),
    }
    done = Event()

    def write(signal):
        samples = []
        retries = 0
        peak_pending = 0
        for body in bodies[signal]:
            start = perf_counter_ns()
            for attempt in range(4):
                try:
                    post(url, "/v1/" + signal, body)
                    break
                except HTTPError as error:
                    error.close()
                    if error.code != 503 or attempt == 3 or error.headers.get("Retry-After") != "1":
                        raise
                    status = wait_status(url, lambda s: True, logs=signal == "logs")
                    peak_pending = max(peak_pending, status["pending_bytes"])
                    retries += 1
                    sleep(1)
            samples.append(perf_counter_ns() - start)
        return sorted(samples), retries, peak_pending

    def scan():
        scans = 0
        previous = {"request_id": 0, "duration": 0}
        while not done.is_set():
            name = ("request_id", "duration")[scans % 2]
            fields, expected = checks[name]
            result = post(url, "/query", dict(limit=0, **fields))
            if not result["complete"] or not previous[name] <= result["count"] <= expected:
                raise RuntimeError(result)
            previous[name] = result["count"]
            scans += 1
        return scans

    stats = {"items": count * 2}
    env = dict(local_env(), GS_SEAL_MS=str(seal_ms))
    with tempfile.TemporaryDirectory(dir=directory) as root:
        with server(root, env=env) as url, ThreadPoolExecutor(3) as pool:
            start = perf_counter_ns()
            writers = {key: pool.submit(write, key) for key in bodies}
            reader = pool.submit(scan)
            try:
                for key, writer in writers.items():
                    samples, retries, peak_pending = writer.result()
                    stats[key + "_retries"] = retries
                    stats[key + "_max_pending_at_retry"] = peak_pending
                    stats[key + "_p95_ns"] = samples[(95 * len(samples) - 1) // 100]
                    stats[key + "_max_ns"] = samples[-1]
                stats["items_s"] = round(count * 2e9 / (perf_counter_ns() - start))
            finally:
                done.set()
            stats["live_scans"] = reader.result()
            for key in bodies:
                status = wait_status(url, lambda s: not s["pending"], logs=key == "logs")
                if status["accepted"] != len(bodies[key]):
                    raise RuntimeError(status)
                stats[key + "_bytes"] = status["bytes"]
                stats[key + "_replayed"] = status["replayed"]
            stats["drained_items_s"] = round(count * 2e9 / (perf_counter_ns() - start))
            stats.update(peak_kib=status["peak_kib"], cpu_seconds=status["cpu_seconds"])
            for key, args in checks.items():
                stats[key + "_ns"] = median(query(url, *args) for _ in range(5))
        with server(root, env=env) as url:
            for args in checks.values():
                query(url, *args)
    return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory")
    parser.add_argument("--batches", type=int, default=32)
    parser.add_argument("--size", type=int, default=1024)
    parser.add_argument("--seal-ms", type=int, default=0, help="use 100 for normal batching")
    args = parser.parse_args()
    if not 0 <= args.seal_ms <= 60000:
        parser.error("seal interval must be between 0 and 60000 ms")
    if min(args.batches, args.size) < 1 or args.size % 128:
        parser.error("use positive inputs and a multiple of 128 records per batch")
    print(json.dumps(run(args.directory, workload(args.batches, args.size), args.size, args.seal_ms)))
