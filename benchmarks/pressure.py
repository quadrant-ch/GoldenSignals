"""Measure outstanding WAL work during a burst with and without full scans."""

import argparse
import json
import math
import tempfile
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from time import perf_counter

from benchmarks.compare import workload
from benchmarks.paths import ms, query
from tests.support import post, server, wait_status


def scan_loop(url, done, total):
    durations = []
    previous = 0
    while not done.is_set():
        start = perf_counter()
        result = post(url, "/query", {"limit": 0})
        durations.append(ms(start))
        if not result["complete"] or not previous <= result["count"] <= total:
            raise RuntimeError(result)
        previous = result["count"]
    return durations


def run(bodies, points, scans):
    total = len(bodies) * points
    with (
        tempfile.TemporaryDirectory() as root,
        server(root) as url,
        ThreadPoolExecutor(1) as pool,
    ):
        acks = []
        samples = []
        done = Event()
        first = perf_counter()
        worker = None
        try:
            for i, body in enumerate(bodies, 1):
                start = perf_counter()
                post(url, "/v1/metrics", body)
                acks.append(ms(start))
                if scans and i == 1:
                    worker = pool.submit(scan_loop, url, done, total)
                if i % 8 == 0:
                    samples.append(wait_status(url, lambda s: True))
            ack = ms(first)
            status = wait_status(url, lambda s: s["pending"] == 0)
            sealed = ms(first)
        finally:
            done.set()
        times = worker.result() if worker else []
        if scans and not times:
            raise RuntimeError("no overlapping scans")
        query(url, total)
        return dict(
            points=total,
            scans=len(times),
            longest_scan_ms=max(times, default=None),
            ack_points_s=round(total * 1000 / ack),
            sealed_points_s=round(total * 1000 / sealed),
            ack_p95_ms=sorted(acks)[math.ceil(len(acks) * 0.95) - 1],
            drain_ms=round(sealed - ack, 3),
            max_sampled_pending=max(s["pending"] for s in samples),
            max_sampled_bytes=max(s["bytes"] for s in samples),
            sealed_bytes=status["bytes"],
            peak_kib=status["peak_kib"],
            cpu_s=status["cpu_seconds"],
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=6)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    for turnover in (False, True):
        bodies = [workload(i, 1024, turnover) for i in range(96)]
        for r in range(args.rounds):
            for scans in (False, True) if r % 2 == 0 else (True, False):
                record = run(bodies, 1024, scans)
                record.update(workload="turnover" if turnover else "stable", round=r + 1)
                print(json.dumps(record), flush=True)


if __name__ == "__main__":
    main()
