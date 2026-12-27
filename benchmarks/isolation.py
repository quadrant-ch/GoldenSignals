"""Measure durable exports with a fixed history and a continuously active reader."""

import argparse
import json
import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from statistics import median
from threading import Event
from time import perf_counter_ns

from benchmarks.mixed import query, workload
from tests.support import local_env, post, server, wait_status


def seed(root, env, bodies, history):
    with server(root, env=env) as url:
        for i in range(history):
            for signal, batches in bodies.items():
                post(url, "/v1/" + signal, batches[i])
        for signal in bodies:
            wait_status(url, lambda s: not s["pending"], logs=signal == "logs")
            query(url, {"signal": signal}, history * 1024)


def measure(root, env, bodies, history, reader):
    done = Event()
    batches = len(bodies["logs"])
    fields = {"signal": "logs", "where": {"request.id": "req-0"}}
    if reader == "window":
        # The first 1,024 log timestamps, one millisecond apart.
        fields["end"] = 1700000000000000000 + 1024 * 1000000

    def scan():
        samples = []
        while not done.is_set():
            samples.append(query(url, fields, 1))
        return samples

    def write(signal):
        samples = []
        for body in bodies[signal][history:]:
            start = perf_counter_ns()
            post(url, "/v1/" + signal, body)
            samples.append(perf_counter_ns() - start)
        return sorted(samples)[(95 * len(samples) - 1) // 100]

    with server(root, env=env) as url, ThreadPoolExecutor(3) as pool:
        start = perf_counter_ns()
        if reader != "off":
            scans = pool.submit(scan)
        writers = {signal: pool.submit(write, signal) for signal in bodies}
        try:
            stats = {key + "_p95_ns": task.result() for key, task in writers.items()}
            elapsed = perf_counter_ns() - start
        finally:
            done.set()
        stats["items_s"] = round(2048e9 * (batches - history) / elapsed)
        if reader != "off":
            samples = scans.result()
            stats.update(query_ns=median(samples), scans=len(samples))
        for signal in bodies:
            status = wait_status(url, lambda s: not s["pending"], logs=signal == "logs")
            if status["accepted"] != batches - history:
                raise RuntimeError(status)
        stats["peak_kib"] = status["peak_kib"]
        for signal in bodies:
            query(url, {"signal": signal}, batches * 1024)
        return stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory")
    parser.add_argument("--history", type=int, default=256)
    parser.add_argument("--batches", type=int, default=64)
    parser.add_argument("--rounds", type=int, default=1)
    args = parser.parse_args()
    if min(args.history, args.batches, args.rounds) < 1:
        parser.error("all counts must be positive")
    bodies = workload(args.history + args.batches, 1024)
    env = dict(local_env(), GS_SEAL_MS="0")
    with tempfile.TemporaryDirectory(dir=args.directory) as tmp:
        sealed = Path(tmp) / "sealed"
        seed(sealed, env, bodies, args.history)
        for i in range(args.rounds):
            for mode in ("off", "window", "full")[::(-1)**i]:
                with tempfile.TemporaryDirectory(dir=tmp) as root:
                    shutil.copytree(sealed, root, dirs_exist_ok=True)
                    result = measure(root, env, bodies, args.history, mode)
                    print(json.dumps(dict(reader=mode, **result)), flush=True)
