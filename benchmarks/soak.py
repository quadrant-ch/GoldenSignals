"""Run a paced high-turnover sender with a concurrent count reader on Linux."""

import argparse
import json
import math
import tempfile
from collections import deque
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path
from threading import Event
from time import perf_counter, sleep

from benchmarks.compare import workload
from benchmarks.ingest import token_files
from benchmarks.paths import ms, query
from tests.support import local_env, post, server, server_process, wait_status


def resident(pid):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    raise RuntimeError("missing process memory sample")


def reader(url, done, expiring, token):
    last = 0
    timings = []
    while not done.wait(1):
        start = perf_counter()
        result = post(url, "/query", {"limit": 0}, token)
        timings.append(ms(start))
        if not result["complete"] or (not expiring and result["count"] < last):
            raise RuntimeError(result)
        last = result["count"]
    return timings


def batches(pool):
    # Bound the number of prefetched requests even during slow disk syncs.
    pending = deque(pool.submit(workload, i, 1024, True) for i in range(16))
    i = len(pending)
    while True:
        body = pending.popleft().result()
        pending.append(pool.submit(workload, i, 1024, True))
        i += 1
        yield body


def retained_points(root, total, expiring):
    if not expiring:
        return total
    # The workload advances one timestamp every 64 points. With one
    # sequential sender, expiry can remove only a prefix of that history.
    manifests = sorted(Path(root).glob("*.json"), key=lambda f: int(f.stem))
    if not manifests:
        raise RuntimeError("no retained history")
    first = json.loads(manifests[0].read_bytes())["first"]
    expired = (first - 1700000000000000000) // 10000000000 * 64
    if not 0 < expired < total or expired % 1024:
        raise RuntimeError("expected a partially expired history")
    return total - expired


def run(root, seconds, rate, bodies, retention, seal_ms, auth):
    keys = token_files(root) if auth else {}
    token = "Q"*32 if auth else None
    ingest = "I"*32 if auth else None
    root = Path(root) / "data"
    env = dict(local_env(), **keys)
    if retention:
        env["GS_LOCAL_SECONDS"] = str(retention)
    if seal_ms is not None:
        env["GS_SEAL_MS"] = str(seal_ms)
    first = next(bodies)
    with server_process(root, env=env) as (url, process), ThreadPoolExecutor(1) as pool:
        done = Event()
        worker = pool.submit(reader, url, done, retention, token)
        start = perf_counter()
        sent = 0
        sample = 10
        acks = []
        try:
            while perf_counter() - start < seconds:
                body = next(bodies) if sent else first
                sleep(max(0, start + sent * 1024 / rate - perf_counter()))
                if perf_counter() - start >= seconds:
                    break
                tick = perf_counter()
                post(url, "/v1/metrics", body, ingest)
                acks.append(ms(tick))
                sent += 1
                if perf_counter() - start >= sample:
                    report(url, process.pid, start, sent, acks, token)
                    acks.clear()
                    sample += 10
        finally:
            done.set()
        elapsed = perf_counter() - start
        scans = worker.result()
        if not scans or not sent:
            raise RuntimeError("insufficient load")
        if acks:
            report(url, process.pid, start, sent, acks, token)
        status = wait_status(url, lambda s: not s["pending"], token)
        if status["accepted"] != sent:
            raise RuntimeError(status)
        if not retention:
            query(url, sent * 1024, token=token)
        rss = resident(process.pid)
    retained = retained_points(root, sent * 1024, retention)
    # Restart with the normal long window to freeze the retained suffix.
    tick = perf_counter()
    with server(root, env=dict(local_env(), **keys)) as url:
        restart = ms(tick)
        count_ms = query(url, retained, token=token)
        query(url, retained // 16, name="storage.duration", token=token)
    return dict(
        auth=auth,
        recovered_points=retained,
        accepted_points=sent * 1024,
        retention_seconds=retention,
        seal_ms=seal_ms,
        target_points_s=rate,
        achieved_points_s=round(sent * 1024 / elapsed),
        restart_ms=restart,
        recovered_count_ms=count_ms,
        scans=len(scans),
        max_scan_ms=max(scans),
        drained_rss_kib=rss,
        sealed_bytes=status["bytes"],
        segments=status["last"],
        retained_segments=len(list(Path(root).glob("*.json"))),
        replayed=status["replayed"],
    )


def report(url, pid, start, sent, acks, token):
    status = wait_status(url, lambda s: True, token)
    sample = dict(
        seconds=round(perf_counter() - start, 3),
        points=sent * 1024,
        rss_kib=resident(pid),
        peak_kib=status["peak_kib"],
        pending_bytes=status["pending_bytes"],
        logical_bytes=status["bytes"],
        queue_ms=status["queue_ns"] / 1e6,
        catalog_wait_ms=status["catalog_wait_ns"] / 1e6,
        validation_ms=status["validation_ns"] / 1e6,
        wal_ms=status["wal_ns"] / 1e6,
        ack_p95_ms=sorted(acks)[math.ceil(0.95 * len(acks)) - 1],
    )
    print(json.dumps(sample), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--auth", action="store_true")
    parser.add_argument("--directory", help="parent of a fresh temporary store")
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--rate", type=int, default=32768, help="target points per second")
    parser.add_argument("--retention", type=int, default=0, help="local seconds, 0 keeps all")
    parser.add_argument("--seal-ms", type=int, help="override server sealing interval")
    args = parser.parse_args()
    if args.retention and not 2 <= args.retention <= args.seconds - 5:
        parser.error("retention must allow at least five seconds of expiry")
    if args.seal_ms is not None and not 0 <= args.seal_ms <= 60000:
        parser.error("invalid sealing interval")
    if args.seconds < 10 or args.rate < 1024:
        parser.error("need at least 10 seconds and 1024 points per second")
    with tempfile.TemporaryDirectory(dir=args.directory) as root, ProcessPoolExecutor(4) as pool:
        result = run(root, args.seconds, args.rate, batches(pool), args.retention, args.seal_ms, args.auth)
        print(json.dumps(result))


if __name__ == "__main__":
    main()
