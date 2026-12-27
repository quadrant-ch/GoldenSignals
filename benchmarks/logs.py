"""Measure durable log exports, storage and selective queries on synthetic requests."""

import argparse
import json
import random
import tempfile
from statistics import median
from time import perf_counter_ns

from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest

from tests.support import FORMATS, local_env, post, server, wait_status


def workload(batches, size, *, unique=False):
    rng = random.Random(42)
    bodies = []
    for batch in range(batches):
        req = ExportLogsServiceRequest()
        res = req.resource_logs.add()
        res.resource.attributes.add(key="service.name").value.string_value = "storage"
        records = res.scope_logs.add().log_records
        for j in range(size):
            i = batch * size + j
            error = i % 128 == 0
            record = records.add(time_unix_nano=1700000000000000000 + i * 1000000,
                                 severity_number=17 if error else 9,
                                 severity_text="ERROR" if error else "INFO",
                                 trace_id=rng.randbytes(16), span_id=rng.randbytes(8))
            record.body.string_value = f"GET /objects/{i} " + ("timeout" if error else "ok")
            record.attributes.add(key="bucket").value.string_value = f"bucket-{i % 64}"
            if unique:
                record.attributes.add(key="request.id").value.string_value = f"req-{i}"
        bodies.append(req.SerializeToString())
    return bodies


def run(directory, fmt, bodies, count):
    env = dict(local_env(), GS_SEAL_MS="0")
    with tempfile.TemporaryDirectory(dir=directory) as root, server(root, fmt, env) as url:
        start = perf_counter_ns()
        for body in bodies:
            post(url, "/v1/logs", body)
        elapsed = perf_counter_ns() - start
        status = wait_status(url, lambda s: not s["pending"], logs=True)
        if status["accepted"] != len(bodies) or status["last"] != len(bodies):
            raise RuntimeError(status)
        result = dict(format=fmt, records=count, records_s=round(count * 1e9 / elapsed),
                      storage_bytes=status["bytes"], peak_kib=status["peak_kib"])
        for name, filters, expected in [
            ("count", {}, count),
            ("severity", {"min_severity": 17}, count // 128),
            ("attribute", {"where": {"bucket": "bucket-0"}}, count // 64),
            ("text", {"contains": "timeout"}, count // 128),
            ("trace", {"trace_id": random.Random(42).randbytes(16).hex()}, 1),
        ]:
            samples = []
            for _ in range(5):
                start = perf_counter_ns()
                response = post(url, "/query", dict(signal="logs", limit=0, **filters))
                samples.append(perf_counter_ns() - start)
                if not response["complete"] or response["count"] != expected:
                    raise RuntimeError((name, expected, response))
            result[name + "_ns"] = median(samples)
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory")
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--batches", type=int, default=32)
    parser.add_argument("--size", type=int, default=1024)
    args = parser.parse_args()
    if min(args.rounds, args.batches, args.size) < 1 or args.size % 128:
        parser.error("use positive inputs and a multiple of 128 records per batch")
    bodies = workload(args.batches, args.size)
    for i in range(args.rounds):
        for fmt in FORMATS[::(-1)**i]:
            print(json.dumps(run(args.directory, fmt, bodies, args.batches * args.size)), flush=True)
