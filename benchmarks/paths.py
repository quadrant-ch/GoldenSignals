"""Compare fixed point counts across batch sizes, tiers and query shapes."""

import argparse
import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from statistics import median
from time import perf_counter

from benchmarks.compare import workload
from tests.support import FORMATS, post, s3, server, wait_status

# Multiples of 192 preserve the operation, metric, bucket and timestamp mix
# when the synthetic generator starts a new request.
TOTAL = 12288
SIZES = (192, 1536)


def ms(start):
    return round(1000 * (perf_counter() - start), 3)


def query(url, count=TOTAL, limit=0, token=None, **filters):
    start = perf_counter()
    result = post(url, "/query", dict(filters, limit=limit), token)
    elapsed = ms(start)
    if (
        not result["complete"]
        or result["count"] != count
        or len(result["rows"]) != min(limit, count)
    ):
        raise RuntimeError("incorrect scan result")
    return elapsed


def ingest(url, payloads, clients):
    def send(data):
        start = perf_counter()
        post(url, "/v1/metrics", data)
        return ms(start)

    with ThreadPoolExecutor(clients) as pool:
        start = perf_counter()
        times = list(pool.map(send, payloads))
        ack = ms(start)
        status = wait_status(url, lambda s: not s["pending"])
        sealed = ms(start)
    if status.get("accepted", len(payloads)) != len(payloads):
        raise RuntimeError(status)
    if not 1 <= status["last"] <= len(payloads):
        raise RuntimeError(status)
    return dict(
        segments=status["last"],
        commits=status.get("commits", len(payloads)),
        ack_ms=ack,
        ack_median_ms=median(times),
        ack_max_ms=max(times),
        sealed_ms=sealed,
        cpu_s=status["cpu_seconds"],
        peak_kib=status["peak_kib"],
    )


def local(fmt, payloads, clients):
    with tempfile.TemporaryDirectory() as root:
        with server(root, fmt) as url:
            result = ingest(url, payloads, clients)
            result["scan_ms"] = query(url)
            if clients == 1:
                result["name_ms"] = query(url, TOTAL // 16, name="storage.duration")
                result["rows_ms"] = query(url, limit=1000)
                result["window_ms"] = query(url, 64, end=1700000010000000000)
                result["miss_ms"] = query(url, 0, end=1)
            files = [p.stat() for p in Path(root).iterdir()]
            result["logical"] = sum(f.st_size for f in files)
            result["allocated"] = sum(f.st_blocks * 512 for f in files)
        start = perf_counter()
        with server(root, fmt) as url:
            result["restart_ms"] = ms(start)
            query(url)
        return result


def replay(fmt, payloads):
    with tempfile.TemporaryDirectory() as root:
        Path(root, "mode").write_text("local")
        for i, data in enumerate(payloads, 1):
            Path(root, f"{i}.wal").write_bytes(data)
        start = perf_counter()
        with server(root, fmt) as url:
            ready = ms(start)
            wait_status(url, lambda s: not s["pending"])
            drained = ms(start)
            query(url)
            return dict(wal_ready_ms=ready, wal_drained_ms=drained)


def tiered(fmt, payloads, env, client):
    with tempfile.TemporaryDirectory() as root:
        with server(root, fmt, env) as url:
            start = perf_counter()
            result = ingest(url, payloads, 1)
            wait_status(url, lambda s: s["published"] == result["segments"])
            result["published_ms"] = ms(start)
            query(url)
        # Simulate eviction of the older half after successful publication.
        for i in range(1, result["segments"] // 2 + 1):
            Path(root, f"{i}.seg").unlink()
        with server(root, fmt, env) as url:
            result["mixed_ms"] = query(url)
    with tempfile.TemporaryDirectory() as fresh:
        start = perf_counter()
        with server(fresh, fmt, env) as url:
            result["fresh_ms"] = ms(start)
            result["remote_ms"] = query(url)
            result["remote_window_ms"] = query(url, 64, end=1700000010000000000)
    prefix = env["GS_S3_URL"].split("/metrics/")[1] + "/"
    objects = client.list_objects_v2(Bucket="metrics", Prefix=prefix)["Contents"]
    if len(objects) != 2 * result["segments"] + 1:
        raise RuntimeError("publication count mismatch")
    result["s3_bytes"] = sum(o["Size"] for o in objects)
    result["segment_bytes"] = sum(
        o["Size"] for o in objects if o["Key"].endswith(".seg")
    )
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=6)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    with s3() as (env, client):
        for turnover in (False, True):
            bodies = {
                size: [workload(i, size, turnover) for i in range(TOTAL // size)]
                for size in SIZES
            }
            for r in range(args.rounds):
                step = -1 if r % 2 else 1
                for size in SIZES[::step]:
                    for fmt in FORMATS[::step]:
                        payloads = bodies[size]
                        suffix = f"{int(turnover)}/{r}/{size}/{fmt[0]}"
                        remote = dict(env, GS_S3_URL=f"{env['GS_S3_URL']}/{suffix}")
                        record = dict(
                            workload="turnover" if turnover else "stable",
                            round=r + 1,
                            format=fmt,
                            batch=size,
                            points=TOTAL,
                            local=local(fmt, payloads, 1),
                            parallel=local(fmt, payloads, 4),
                            replay=replay(fmt, payloads),
                            tiered=tiered(fmt, payloads, remote, client),
                        )
                        print(json.dumps(record), flush=True)


if __name__ == "__main__":
    main()
