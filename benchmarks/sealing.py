"""Measure recovery through the last sealed WAL, including durable file writes."""

import argparse
import json
import shutil
import tempfile
from pathlib import Path
from time import perf_counter_ns

from benchmarks.mixed import query, workload
from tests.support import local_env, post, server, wait_status


def seed(root):
    # Capture real checksummed frames without including client generation in the timer.
    with server(root, env=dict(local_env(), GS_SEAL_MS="60000")) as url:
        for signal, batches in workload(4, 1024).items():
            for body in batches:
                post(url, "/v1/" + signal, body)
            status = wait_status(url, lambda s: True, logs=signal == "logs")
            if status["last"] != 1 or status["pending"] != 1 or status["accepted"] != 4:
                raise RuntimeError(status)


def measure(template, signal, segments):
    with tempfile.TemporaryDirectory(dir=template.parent) as directory:
        root = Path(directory)
        for store in (root, root / "logs"):
            store.mkdir(exist_ok=True)
            source = template / store.relative_to(root)
            shutil.copyfile(source / "mode", store / "mode")
        store = root if signal == "metrics" else root / "logs"
        wal = template / store.relative_to(root) / "1.wal"
        for i in range(1, segments + 1):
            shutil.copyfile(wal, store / f"{i}.wal")
        start = perf_counter_ns()
        with server(root) as url:
            status = wait_status(url, lambda s: not s["pending"], logs=signal == "logs")
            elapsed = perf_counter_ns() - start
            if status["replayed"] != segments or status["last"] != segments or status["pending_bytes"]:
                raise RuntimeError(status)
            query(url, {"signal": signal}, 4096 * segments)
            key, value = ("bucket", "bucket-0") if signal == "metrics" else ("request.id", "req-0")
            query(url, {"signal": signal, "where": {key: value}}, segments)
        if any(store.glob("*.wal")) or len(list(store.glob("*.seg"))) != segments:
            raise RuntimeError("unexpected files after sealing")
        return dict(elapsed_ns=elapsed, items_s=round(4096e9 * segments / elapsed),
                    cpu_seconds=status["cpu_seconds"], peak_kib=status["peak_kib"],
                    stored_bytes=status["bytes"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory")
    parser.add_argument("--segments", type=int, default=48)
    args = parser.parse_args()
    if not 1 <= args.segments <= 64:
        parser.error("use 1 to 64 segments")
    with tempfile.TemporaryDirectory(dir=args.directory) as tmp:
        template = Path(tmp) / "template"
        seed(template)
        for signal in ("metrics", "logs"):
            print(json.dumps(dict(signal=signal, **measure(template, signal, args.segments))), flush=True)
