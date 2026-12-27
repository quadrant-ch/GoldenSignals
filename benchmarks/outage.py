"""Exercise backpressure and recovery against a disposable loopback bucket."""

import argparse
import json
import tempfile
from pathlib import Path
from time import perf_counter
from urllib.error import HTTPError

from benchmarks.compare import workload
from benchmarks.paths import ms, query
from tests.support import post, s3, server, wait_status

BUDGET = 128 * 1024


def run(bodies, bucket):
    with s3() as (env, client), tempfile.TemporaryDirectory() as root:
        # Moto keeps its in-memory buckets when its HTTP listener restarts.
        client.create_bucket(Bucket=bucket)
        env["GS_S3_URL"] = env["GS_S3_URL"].replace("/metrics/run", f"/{bucket}/run")
        env.update(GS_LOCAL_SECONDS="0", GS_MAX_BYTES=str(BUDGET))
        with server(root, env=env) as url:
            client.delete_bucket(Bucket=bucket)
            for accepted, body in enumerate(bodies):
                start = perf_counter()
                try:
                    post(url, "/v1/metrics", body)
                except HTTPError as error:
                    reject = ms(start)
                    if error.code != 503 or not error.headers.get("Retry-After"):
                        raise
                    break
                # Isolate admission against sealed, unpublished data.
                wait_status(url, lambda s: not s["pending"])
            else:
                raise RuntimeError("expected backpressure")
            status = wait_status(url, lambda s: not s["pending"])
            if (
                not accepted
                or status["last"] != accepted
                or status["published"]
                or status["bytes"] + len(body) <= BUDGET
            ):
                raise RuntimeError(status)
            local = query(url, accepted * 1024)
            client.create_bucket(Bucket=bucket)
            start = perf_counter()
            wait_status(url, lambda s: s["published"] == accepted)
            recovery = ms(start)
            if list(Path(root).glob("*.seg")):
                raise RuntimeError("published segments were not evicted")
            remote = query(url, accepted * 1024)
            post(url, "/v1/metrics", body)
            wait_status(url, lambda s: s["published"] == accepted + 1)
            query(url, (accepted + 1) * 1024)
            client.delete_object(Bucket=bucket, Key="run/1.seg")
            start = perf_counter()
            partial = post(url, "/query", {"limit": 0})
            partial_ms = ms(start)
            if (
                partial["complete"]
                or partial["missing"] != [1]
                or partial["count"] != accepted * 1024
            ):
                raise RuntimeError(partial)
            return dict(
                accepted=accepted,
                retained=status["bytes"],
                rejected_ms=reject,
                local_ms=local,
                recovery_ms=recovery,
                remote_ms=remote,
                partial_ms=partial_ms,
            )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=6)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    for turnover in (False, True):
        bodies = [workload(i, 1024, turnover) for i in range(64)]
        for r in range(args.rounds):
            record = run(bodies, f"outage-{int(turnover)}-{r}")
            record.update(workload="turnover" if turnover else "stable", round=r + 1)
            print(json.dumps(record), flush=True)


if __name__ == "__main__":
    main()
