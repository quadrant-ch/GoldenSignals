"""Compare sealed local storage with uncompressed OTLP Protobuf payloads."""

import argparse
import json
import tempfile

from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest

from benchmarks import compare, logs
from benchmarks.mixed import query
from tests.support import post, server, wait_status


def gauges(index):
    req = ExportMetricsServiceRequest()
    resource = req.resource_metrics.add()
    resource.resource.attributes.add(key="service.name").value.string_value = "storage"
    gauge = resource.scope_metrics.add().metrics.add(name="storage.bytes").gauge
    for j in range(1024):
        point = gauge.data_points.add(time_unix_nano=1700000000000000000 + index * 15000000000,
                                       as_int=1000000 + j * 11 + index * 7)
        point.attributes.add(key="bucket").value.string_value = f"bucket-{j}"
    return req.SerializeToString()


def measure(directory, signal, data):
    count = len(data) * 1024
    with tempfile.TemporaryDirectory(dir=directory) as root, server(root) as url:
        for body in data:
            post(url, "/v1/" + signal, body)
        status = wait_status(url, lambda s: not s["pending"], logs=signal == "logs")
        query(url, {"signal": signal}, count)
        raw = sum(map(len, data))
        stored = status["bytes"]
        return dict(items=count, otlp_bytes=raw, stored_bytes=stored, segments=status["last"],
                    ratio=round(raw / stored, 2), bytes_per_item=round(stored / count, 3))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory")
    parser.add_argument("--batches", type=int, default=256)
    args = parser.parse_args()
    if args.batches < 1:
        parser.error("use a positive batch count")
    for case in ("gauges", "stable", "turnover", "logs"):
        if case == "logs":
            data = logs.workload(args.batches, 1024, unique=True)
        elif case == "gauges":
            data = [gauges(i) for i in range(args.batches)]
        else:
            data = [compare.workload(i, 1024, case == "turnover") for i in range(args.batches)]
        result = measure(args.directory, "logs" if case == "logs" else "metrics", data)
        print(json.dumps(dict(case=case, **result)), flush=True)
