"""Replay identical paced batches with each sealing delay in balanced order."""

import argparse
import itertools
import json
import math
import tempfile
from pathlib import Path
from time import perf_counter, sleep

from benchmarks.compare import workload
from benchmarks.paths import ms, query
from tests.support import local_env, post, server, wait_status


def run(bodies, delay):
    env = dict(local_env(), GS_SEAL_MS=str(delay))
    with tempfile.TemporaryDirectory() as root, server(root, env=env) as url:
        acks = []
        start = perf_counter()
        for i, body in enumerate(bodies):
            sleep(max(0, start + i / 32 - perf_counter()))
            tick = perf_counter()
            post(url, "/v1/metrics", body)
            acks.append(ms(tick))
        end = perf_counter()
        status = wait_status(url, lambda s: not s["pending"])
        drained = ms(end)
        if status["accepted"] != len(bodies):
            raise RuntimeError(status)
        count = len(bodies) * 1024
        scan = query(url, count)
        filtered = query(url, count // 16, name="storage.duration")
        timings = {
            key: status[key]
            for key in ("validation_ns", "queue_ns", "catalog_wait_ns", "wal_ns")
            if key in status
        }
        return dict(
            seal_ms=delay,
            points=count,
            segments=status["last"],
            allocated=sum(f.stat().st_blocks * 512 for f in Path(root).iterdir()),
            logical=status["bytes"],
            cpu_s=status["cpu_seconds"],
            peak_kib=status["peak_kib"],
            ack_p95_ms=sorted(acks)[math.ceil(len(acks) * 0.95) - 1],
            send_ms=round(1000 * (end - start), 3),
            drain_ms=drained,
            scan_ms=scan,
            filtered_ms=filtered,
            **timings,
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batches", type=int, default=64)
    args = parser.parse_args()
    if not 1 <= args.batches <= 1024:
        parser.error("expected 1 to 1024 batches")
    bodies = [workload(i, 1024, True) for i in range(args.batches)]
    for r, order in enumerate(itertools.permutations((20, 100, 250)), 1):
        for delay in order:
            print(json.dumps(dict(run(bodies, delay), round=r)), flush=True)


if __name__ == "__main__":
    main()
