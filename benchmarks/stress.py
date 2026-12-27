"""Exercise concurrent metric writes, queries, tier rewrites and an S3 outage."""

import argparse
import json
import logging
import math
import tempfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event, Thread
from time import perf_counter, sleep
from uuid import uuid4

from benchmarks.compare import ExportMetricsServiceRequest
from benchmarks.soak import resident
from tests.support import local_env, post, server, server_process, wait_status

NS = 10**9
POINTS = 1024
QUERY = {"op": "sum", "name": "size", "step": 60 * NS}


@contextmanager
def bucket():
    import boto3
    from moto.server import create_backend_app
    from werkzeug.serving import make_server

    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    app = create_backend_app("s3")
    offline = Event()
    calls = Counter()

    def service(env, reply):
        if offline.is_set():
            calls["unavailable"] += 1
            reply("503 Service Unavailable", [])
            return [b""]
        calls[env["REQUEST_METHOD"]] += 1
        return app(env, reply)

    with make_server("127.0.0.1", 0, service, threaded=True) as http:
        worker = Thread(target=http.serve_forever, daemon=True)
        worker.start()
        try:
            endpoint = f"http://127.0.0.1:{http.server_port}"
            client = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1",
                                  aws_access_key_id="test", aws_secret_access_key="test")
            name = f"metrics-{uuid4().hex}"
            client.create_bucket(Bucket=name)
            env = dict(local_env(), GS_S3_URL=f"{endpoint}/{name}/data",
                       AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test")
            yield env, offline, calls
        finally:
            http.shutdown()
            worker.join()


def payload(index):
    req = ExportMetricsServiceRequest()
    gauge = req.resource_metrics.add().scope_metrics.add().metrics.add(name="size").gauge
    for i in range(POINTS):
        p = gauge.data_points.add(time_unix_nano=(index * 60 + i % 30) * NS,
                                  as_int=index * POINTS + i)
        p.attributes.add(key="bucket").value.string_value = str(i % 4)
    return req.SerializeToString()


def verify(result, first=None, last=None):
    rows = result["rows"]
    if not result["complete"] or result["count"] != len(rows) * POINTS:
        raise RuntimeError(str(result)[:300])
    if first is not None and len(rows) != last - first + 1:
        raise RuntimeError((first, last, len(rows)))
    for row in rows:
        i = row["time"] // (60 * NS)
        if first is None:
            first = i
        if i != first or row["value"] != POINTS * (i * POINTS + (POINTS - 1) / 2):
            raise RuntimeError((first, row))
        first += 1


def scan(url, stop, offline):
    times = []
    incomplete = 0
    while not stop.wait(.1):
        start = perf_counter()
        down = offline.is_set()
        result = post(url, "/query", dict(QUERY, limit=10000))
        if result["complete"]:
            verify(result)
            times.append((perf_counter()-start)*1000)
        elif not (down or offline.is_set()) or not result.get("missing"):
            raise RuntimeError(str(result)[:300])
        else:
            incomplete += 1
    return times, incomplete


def p95(values):
    return round(sorted(values)[math.ceil(.95 * len(values))-1], 3)


def run(directory, seconds, rate):
    bodies = [payload(i+1) for i in range(seconds*rate)]
    with (bucket() as (env, offline, calls), tempfile.TemporaryDirectory(dir=directory) as root,
          tempfile.TemporaryDirectory(dir=directory) as fresh):
        config = dict(env, GS_SEAL_MS="0", GS_LOCAL_SECONDS="3", GS_S3_SECONDS="7",
                      GS_LOCAL_STEP_SECONDS="60", GS_S3_STEP_SECONDS="30")
        stop = Event()
        acks, samples = [], []
        restored = caught_up = None
        outage_start = len(bodies)//2
        outage_end = outage_start + 2*rate
        with server_process(root, env=config) as (url, process), ThreadPoolExecutor(1) as pool:
            job = pool.submit(scan, url, stop, offline)
            start = perf_counter()
            try:
                for i, body in enumerate(bodies):
                    sleep(max(0, start+i/rate-perf_counter()))
                    if i == outage_start:
                        offline.set()
                    if i == outage_end:
                        offline.clear()
                        restored = perf_counter()
                    tick = perf_counter()
                    post(url, "/v1/metrics", body)
                    acks.append((perf_counter()-tick)*1000)
                    if (i+1) % rate == 0:
                        s = wait_status(url, lambda s: True)
                        if restored is not None and caught_up is None and s["published"] >= outage_end:
                            caught_up = perf_counter() - restored
                        samples.append([s["published"], s["expired_through"], s["compacted"],
                                        s["last"]-s["published"], s["bytes"], resident(process.pid)])
                elapsed = perf_counter()-start
            finally:
                offline.clear()
                stop.set()
            queries, gaps = job.result()
            s = wait_status(url, lambda s: s["published"] == len(bodies) and not s["pending"])
            if caught_up is None:
                caught_up = perf_counter() - restored
            if (s["accepted"] != len(bodies) or not calls["unavailable"] or not s["compacted"]
                    or not gaps or not queries or s["last"] != len(bodies)):
                raise RuntimeError(s)
            requests = dict(calls)
        # Stop expiry while comparing independently recovered histories.
        with server(root, env=env) as url:
            floor = wait_status(url, lambda s: True)["expired_through"]
            verify(post(url, "/query", dict(QUERY, limit=10000)), floor+1, len(bodies))
        with server(fresh, env=env) as url:
            remote_floor = wait_status(url, lambda s: True)["expired_through"]
            verify(post(url, "/query", dict(QUERY, limit=10000)), remote_floor+1, len(bodies))
        if not 0 <= floor <= remote_floor < len(bodies):
            raise RuntimeError((floor, remote_floor, len(bodies)))
        return dict(catchup_s=round(caught_up, 3), seconds=seconds, rate=rate, points=len(bodies)*POINTS, elapsed=round(elapsed,3),
                    ack_p95_ms=p95(acks), ack_max_ms=round(max(acks),3), scans=len(queries),
                    query_p95_ms=p95(queries), gaps=gaps, floor=floor, remote_floor=remote_floor,
                    max_lag=max(x[3] for x in samples), compacted=s["compacted"],
                    cpu_s=s["cpu_seconds"], wait_ms=round(s["catalog_wait_ns"]/1e6,3),
                    peak_kib=s["peak_kib"], requests=requests, samples=samples)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory")
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--rate", type=int, default=12, help="exports per second")
    args = parser.parse_args()
    if args.seconds < 12 or args.rate < 1 or args.seconds * args.rate > 10000:
        parser.error("use at least 12 seconds, positive rate and at most 10,000 exports")
    print(json.dumps(run(args.directory, args.seconds, args.rate)))
