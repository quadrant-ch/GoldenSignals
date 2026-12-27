"""Compare sealed bytes and warm averages with and without gauge compaction."""

import argparse
import json
import random
import statistics
import tempfile
from pathlib import Path
from time import perf_counter_ns

from benchmarks.compare import ExportMetricsServiceRequest
from tests.support import local_env, post, server, wait_status


def workload(points):
    rng = random.Random(42)
    expected = 0
    bodies = []
    for batch in range(8):
        req = ExportMetricsServiceRequest()
        gauge = req.resource_metrics.add().scope_metrics.add().metrics.add(name="size").gauge
        for i in range(points):
            value = rng.randrange(1 << 30)
            expected += value
            p = gauge.data_points.add(time_unix_nano=(300 + batch * 300 + i // 32) * 10**9,
                                      as_int=value)
            p.attributes.add(key="bucket").value.string_value = str(i % 32)
        bodies.append(req.SerializeToString())
    return bodies, expected / (points*len(bodies))


def run(directory, compact, bodies, expected, sparse):
    env = dict(local_env(), GS_SEAL_MS="0")
    if compact:
        if sparse:
            env["GS_COMPACT_SEGMENTS"] = str(len(bodies))
        else:
            env["GS_LOCAL_STEP_SECONDS"] = "300"
    target = (1 if sparse else len(bodies)) if compact else 0
    with tempfile.TemporaryDirectory(dir=directory) as root, server(root, env=env) as url:
        start = perf_counter_ns()
        for body in bodies:
            post(url, "/v1/metrics", body)
        status = wait_status(url, lambda s: not s["pending"] and s["compacted"] == target)
        ready_ms = (perf_counter_ns() - start) / 1e6
        timings = []
        for _ in range(21):
            start = perf_counter_ns()
            result = post(url, "/query", {"op": "avg", "name": "size"})
            timings.append(perf_counter_ns() - start)
            if (not result["complete"] or result["count"] != (256 if sparse else 32768)
                    or result["rows"] != [{"value": expected}]):
                raise RuntimeError(result)
        actual = sum(f.stat().st_size for f in Path(root).iterdir() if f.suffix in (".seg", ".roll", ".json"))
        if status["bytes"] != actual:
            raise RuntimeError((status, actual))
        return dict(sparse=sparse, compact=compact, stored_bytes=actual, query_us=statistics.median(timings[1:])/1000,
                    ready_ms=ready_ms, cpu_seconds=status["cpu_seconds"], peak_kib=status["peak_kib"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory")
    parser.add_argument("--sparse", action="store_true", help="merge eight small segments losslessly")
    args = parser.parse_args()
    bodies, expected = workload(32 if args.sparse else 4096)
    for i in range(6):
        for compact in (False, True)[::(-1)**i]:
            print(json.dumps(run(args.directory, compact, bodies, expected, args.sparse)), flush=True)
