import gzip
import json
import socket
import tempfile
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import grpc
from google.protobuf.json_format import MessageToDict

from benchmarks.compare import ExportMetricsServiceRequest, workload
from tests.support import FORMATS, local_env, post, server, wait_status


def send(url, data, media="application/json", encoding="identity"):
    headers = {"Content-Type": media, "Content-Encoding": encoding}
    with urlopen(Request(url + "/v1/metrics", data, headers), timeout=6) as r:
        return r.read()


def fixture():
    req = ExportMetricsServiceRequest.FromString(workload(0, 16, False))
    metrics = req.resource_metrics[0].scope_metrics[0].metrics
    gauge = metrics.add(name="load", description="Load sample")
    gauge.metadata.add(key="origin").value.string_value = "synthetic"
    p = gauge.gauge.data_points.add(as_double=0.0, time_unix_nano=2)
    p.attributes.add(key="raw").value.bytes_value = b"abc"
    p.exemplars.add(as_int=-42, time_unix_nano=1, trace_id=b"a"*16, span_id=b"b"*8)
    gauge.gauge.data_points.add(time_unix_nano=3, flags=1)
    gauge.gauge.data_points.add(time_unix_nano=4, as_double=float("inf"))
    hist = metrics.add(name="size").exponential_histogram
    hist.aggregation_temporality = 1
    p = hist.data_points.add(time_unix_nano=7, scale=-2, count=6, zero_count=1,
                             min=-2, max=9, sum=10, zero_threshold=.01)
    p.positive.offset = -3
    p.positive.bucket_counts.extend([2, 0, 1])
    p.negative.bucket_counts.append(2)
    p.exemplars.add(as_double=1.5)
    s = metrics.add(name="duration").summary.data_points.add(time_unix_nano=9, count=2, sum=5)
    s.quantile_values.add(quantile=.5, value=2.5)
    return req


class Metrics(unittest.TestCase):
    def test_http_equivalence(self):
        req = fixture()
        doc = MessageToDict(req, use_integers_for_enums=True)
        doc["futureField"] = {"v": 2}
        ex = doc["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][3]["gauge"]["dataPoints"][0]["exemplars"][0]
        ex.update(traceId="61"*16, spanId="62"*8)
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as d:
                with server(d, fmt, dict(local_env(), GS_SEAL_MS="500")) as url:
                    data = gzip.compress(req.SerializeToString())
                    self.assertEqual(send(url, data, "application/x-protobuf", "gzip"), b"")
                    raw = post(url, "/query", {})["rows"]
                    self.assertEqual(len(raw), 21)
                    self.assertEqual(raw[-5]["exemplars"][0]["asInt"], "-42")
                    self.assertEqual(raw[-5]["metadata"][0]["key"], "origin")
                    self.assertIsNone(raw[-4]["value"])
                    self.assertEqual(raw[-3]["value"], "Infinity")
                    self.assertEqual(raw[-2]["value"]["positive"]["offset"], -3)
                    self.assertEqual(raw[-1]["value"]["quantileValues"][0]["value"], 2.5)
                    body = json.dumps(doc).encode()
                    self.assertEqual(send(url, body), b"{}")
                    self.assertEqual(send(url, gzip.compress(body), "application/json; charset=utf-8", "gzip"), b"{}")
                    self.assertEqual(post(url, "/query", {})["rows"], raw*3)
                    wait_status(url, lambda s: not s["pending"])
                with server(d, fmt) as url:
                    self.assertEqual(post(url, "/query", {})["rows"], raw*3)
                    result = post(url, "/query", {"name": "load", "op": "avg", "end": 4})
                    self.assertEqual(result["rows"], [{"value": 0}])
                    for name in ("size", "duration", "load"):
                        self.assertFalse(post(url, "/query", {"name": name, "op": "sum"})["complete"])

    def test_bad_http(self):
        with tempfile.TemporaryDirectory() as d, server(d) as url:
            for body in (b'{', b'{}{}', b'{"resourceMetrics":5}', b'{"resourceMetrics":[],"resourceMetrics":[]}'):
                with self.assertRaises(HTTPError) as exc:
                    send(url, body)
                with exc.exception as r:
                    self.assertEqual(r.code, 400)
                    self.assertEqual(json.load(r)["code"], 3)
            self.assertEqual(post(url, "/query", {})["count"], 0)

    def test_grpc(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        env = dict(local_env(), GS_GRPC_PORT=str(port))
        with tempfile.TemporaryDirectory() as d, server(d, env=env) as url:
            with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
                export = channel.unary_unary("/opentelemetry.proto.collector.metrics.v1.MetricsService/Export")
                grpc.channel_ready_future(channel).result(timeout=5)
                with self.assertRaises(grpc.RpcError) as exc:
                    export(b"\xff", timeout=5)
                self.assertEqual(exc.exception.code(), grpc.StatusCode.INVALID_ARGUMENT)
                self.assertEqual(export(fixture().SerializeToString(), compression=grpc.Compression.Gzip, timeout=5), b"")
                self.assertEqual(post(url, "/query", {})["count"], 21)

    def test_retryable_pressure(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        env = dict(local_env(), GS_GRPC_PORT=str(port), GS_MAX_BYTES="1")
        with tempfile.TemporaryDirectory() as d, server(d, env=env) as url:
            req = ExportMetricsServiceRequest.FromString(workload(0, 32, False))
            with self.assertRaises(HTTPError) as exc:
                send(url, json.dumps(MessageToDict(req, use_integers_for_enums=True)).encode())
            with exc.exception as response:
                self.assertEqual(response.code, 503)
                self.assertEqual(json.load(response)["code"], 14)
                self.assertEqual(response.headers["Retry-After"], "1")
            with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
                export = channel.unary_unary("/opentelemetry.proto.collector.metrics.v1.MetricsService/Export")
                with self.assertRaises(grpc.RpcError) as exc:
                    export(req.SerializeToString(), timeout=5)
                self.assertEqual(exc.exception.code(), grpc.StatusCode.UNAVAILABLE)
            self.assertEqual(post(url, "/query", {})["count"], 0)

    def test_json_wal_replay(self):
        with tempfile.TemporaryDirectory() as d:
            with server(d, env=dict(local_env(), GS_SEAL_MS="60000")) as url:
                request = ExportMetricsServiceRequest.FromString(workload(0, 256, True))
                body = json.dumps(MessageToDict(request, use_integers_for_enums=True)).encode()
                send(url, body)
                rows = post(url, "/query", {"limit": 300})["rows"]
                self.assertEqual(len(rows), 256)
            with server(d) as url:
                self.assertEqual(post(url, "/query", {"limit": 300})["rows"], rows)

    def test_no_recorded_value_preserves_previous_histogram(self):
        req = ExportMetricsServiceRequest()
        h = req.resource_metrics.add().scope_metrics.add().metrics.add(name="size").histogram
        h.aggregation_temporality = 2
        h.data_points.add(time_unix_nano=1, count=1, explicit_bounds=[10], bucket_counts=[1, 0])
        h.data_points.add(time_unix_nano=2, flags=1)
        with tempfile.TemporaryDirectory() as d, server(d) as url:
            post(url, "/v1/metrics", req.SerializeToString())
            result = post(url, "/query", {"name": "size", "op": "p50"})
            self.assertEqual(result["rows"], [{"value": 5}])

    def test_escaped_json_and_nested_attributes(self):
        req = ExportMetricsServiceRequest()
        gauge = req.resource_metrics.add().scope_metrics.add().metrics.add(name="a").gauge
        for value in ({"as_int": -7}, {"as_double": 0.5}):
            p = gauge.data_points.add(time_unix_nano=123, **value)
            attrs = p.attributes.add(key='nested"').value.kvlist_value.values
            items = attrs.add(key="data").value.array_value.values
            items.add(string_value='quote"\n\\雪')
            items.add(bool_value=False)
            items.add(int_value=-(2**63))
        doc = json.dumps(MessageToDict(req, use_integers_for_enums=True))
        doc = doc.replace('"name"', r'"n\u0061me"').replace('"123"', '123')
        with tempfile.TemporaryDirectory() as d, server(d) as url:
            send(url, gzip.compress(doc.encode()), encoding="gzip")
            post(url, "/v1/metrics", req.SerializeToString())
            wait_status(url, lambda s: not s["pending"])
            rows = post(url, "/query", {})["rows"]
            self.assertEqual(rows[:2], rows[2:])
            self.assertEqual([r["value"] for r in rows[:2]], [-7, 0.5])
            self.assertEqual(rows[0]["attributes"], [MessageToDict(p.attributes[0])])

    def test_eight_independent_grpc_connections(self):
        from contextlib import ExitStack

        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        env = dict(local_env(), GS_GRPC_PORT=str(port))
        with tempfile.TemporaryDirectory() as d, server(d, env=env) as url, ExitStack() as stack:
            calls = []
            for i in range(8):
                channel = stack.enter_context(grpc.insecure_channel(
                    f"127.0.0.1:{port}", options=(("grpc.use_local_subchannel_pool", 1),),
                ))
                export = channel.unary_unary("/opentelemetry.proto.collector.metrics.v1.MetricsService/Export")
                calls.append(export.future(workload(i, 64, True), timeout=5, wait_for_ready=True))
            for call in calls:
                self.assertEqual(call.result(), b"")
            self.assertEqual(post(url, "/query", {"limit": 0})["count"], 512)

    def test_invalid_compressed_and_nested_inputs(self):
        with tempfile.TemporaryDirectory() as d, server(d) as url:
            for body in (b"broken", gzip.compress(b" " * 4194305),
                         gzip.compress(b'{"resourceMetrics":[{"scopeMetrics":[null]}]}'),
                         gzip.compress(b'{"unknown":42,"resourceMetrics":[]}extra')):
                with self.assertRaises(HTTPError) as exc:
                    send(url, body, encoding="gzip")
                with exc.exception as response:
                    self.assertEqual(response.code, 400)
            self.assertEqual(post(url, "/query", {})["count"], 0)
