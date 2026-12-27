"""Attribute slow OTLP acknowledgements to individual WAL commits."""

import argparse
import json
import math
from contextlib import ExitStack
from time import perf_counter_ns

from benchmarks.compare import workload
from benchmarks.ingest import encode, receiver, sender
from benchmarks.soak import resident
from tests.support import post, wait_status


def latency(samples):
    ordered = sorted(samples)
    return {key: round(ordered[math.ceil(q * len(ordered)) - 1] / 1e6, 3)
            for key, q in (("p50", .5), ("p99", .99), ("p999", .999), ("max", 1))}


def run(directory, seconds, transport="protobuf", compressed=False):
    # Reuse a bounded working set so client allocations stay flat during a stall.
    bodies = [encode(workload(i, 1024, True), transport, compressed) for i in range(64)]
    with receiver(directory, transport) as (url, port, process), ExitStack() as stack:
        send = sender(stack, url, port, transport, compressed)
        send(encode(b"", transport, compressed))
        before = wait_status(url, lambda s: True)
        acks, writes, memory = [], [], []
        slow = wal_slow = 0
        start = perf_counter_ns()
        while perf_counter_ns() - start < seconds * 10**9:
            body = bodies[len(acks) % len(bodies)]
            tick = perf_counter_ns()
            send(body)
            ack = perf_counter_ns() - tick
            # One synchronous client means exactly one commit between snapshots.
            after = wait_status(url, lambda s: True)
            if after["commits"] != before["commits"] + 1:
                raise RuntimeError("expected one WAL commit per export")
            wal = after["wal_ns"] - before["wal_ns"]
            acks.append(ack)
            writes.append(wal)
            if ack >= 20_000_000:
                slow += 1
                wal_slow += wal >= 20_000_000
            before = after
            if perf_counter_ns() - start >= (len(memory) + 1) * 10**9:
                memory.append(resident(process.pid))

        status = wait_status(url, lambda s: not s["pending"])
        result = post(url, "/query", {"limit": 0})
        if (status["accepted"] != len(acks) or not result["complete"]
                or result["count"] != len(acks) * 1024):
            raise RuntimeError((status, result))
        return dict(transport=transport, gzip=compressed,
                    exports=len(acks), ack_ms=latency(acks), wal_ms=latency(writes),
                    ack_ge_20ms=slow, both_ge_20ms=wal_slow, rss_kib=memory,
                    drained_kib=resident(process.pid))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", help="parent of a fresh temporary storage directory")
    parser.add_argument("--transport", choices=("protobuf", "json", "grpc"), default="protobuf")
    parser.add_argument("--gzip", action="store_true")
    parser.add_argument("--seconds", type=int, default=30)
    args = parser.parse_args()
    if args.seconds < 1:
        parser.error("seconds must be positive")
    print(json.dumps(run(args.directory, args.seconds, args.transport, args.gzip)))
