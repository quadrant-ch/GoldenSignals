import gzip
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import grpc
from google.protobuf.json_format import MessageToDict
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from benchmarks.compare import workload
from benchmarks.ingest import token_files
from tests.support import BINARY, FORMATS, local_env, post, s3, server, wait_status
from tests.test_logs import fixture as log_fixture
from tests.test_operations import free_port

EXPORT = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"
TRACE = bytes.fromhex("0123456789abcdef" * 2)
OTHER = bytes.fromhex("fedcba9876543210" * 2)


def fixture():
    req = ExportTraceServiceRequest()
    r = req.resource_spans.add(schema_url="https://example.org/resources")
    r.resource.attributes.add(key="service.name").value.string_value = "storage"
    scope = r.scope_spans.add(schema_url="https://example.org/scopes")
    scope.scope.name = "s3"
    scope.scope.attributes.add(key="tier").value.string_value = "cold"
    root = scope.spans.add(trace_id=TRACE, span_id=b"a"*8, name="GET", kind=2,
                           start_time_unix_nano=10, end_time_unix_nano=90, flags=1,
                           trace_state="example=1", dropped_events_count=1,
                           dropped_links_count=2, dropped_attributes_count=3)
    root.attributes.add(key="bucket").value.string_value = "photos"
    event = root.events.add(name='retry "GET"', time_unix_nano=20, dropped_attributes_count=4)
    event.attributes.add(key="attempt").value.int_value = 2
    link = root.links.add(trace_id=OTHER, span_id=b"c"*8, flags=1,
                          trace_state="example=2", dropped_attributes_count=5)
    link.attributes.add(key="reason").value.string_value = "retry"
    root.status.code = 2
    root.status.message = 'read "timeout"\n'
    child = scope.spans.add(trace_id=TRACE, span_id=b"b"*8, parent_span_id=root.span_id,
                            name="read", kind=3, start_time_unix_nano=12, end_time_unix_nano=45)
    child.status.code = 1
    scope.spans.add(trace_id=OTHER, span_id=b"c"*8, name="GET", kind=2,
                    start_time_unix_nano=5, end_time_unix_nano=5)
    return req


def traces(url, **fields):
    return post(url, "/query", dict(signal="traces", **fields))


class Traces(unittest.TestCase):
    def test_wire_formats_and_recovery(self):
        req = fixture()
        doc = MessageToDict(req, use_integers_for_enums=True)
        spans = doc["resourceSpans"][0]["scopeSpans"][0]["spans"]
        for span, src in zip(spans, req.resource_spans[0].scope_spans[0].spans):
            span.update(traceId=src.trace_id.hex().upper(), spanId=src.span_id.hex())
            if src.parent_span_id:
                span["parentSpanId"] = src.parent_span_id.hex()
            for link, target in zip(span.get("links", []), src.links):
                link.update(traceId=target.trace_id.hex(), spanId=target.span_id.hex())
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as root:
                env = dict(local_env(), GS_SEAL_MS="60000")
                with server(root, fmt, env) as url:
                    post(url, "/v1/traces", req.SerializeToString())
                    request = Request(url + "/v1/traces", gzip.compress(json.dumps(doc).encode()),
                                      {"Content-Type": "application/json", "Content-Encoding": "gzip"})
                    with urlopen(request, timeout=5) as response:
                        self.assertEqual(json.load(response), {})
                    result = traces(url)
                    self.assertTrue(result["complete"])
                    self.assertEqual(result["count"], 6)
                    self.assertEqual(result["rows"][:3], result["rows"][3:])
                    parent, child, other = result["rows"][:3]
                    self.assertEqual(parent["name"], "GET")
                    self.assertEqual(parent["duration_ns"], 80)
                    self.assertEqual(parent["status"], spans[0]["status"])
                    self.assertEqual(parent["events"], spans[0]["events"])
                    self.assertEqual(parent["links"], spans[0]["links"])
                    self.assertEqual(parent["droppedEventsCount"], 1)
                    self.assertEqual(parent["droppedLinksCount"], 2)
                    self.assertEqual(parent["droppedAttributesCount"], 3)
                    self.assertEqual(parent["traceState"], "example=1")
                    self.assertEqual(parent["flags"], 1)
                    self.assertEqual(parent["spanId"], child["parentSpanId"])
                    self.assertEqual(other["duration_ns"], 0)
                    self.assertEqual(traces(url, trace_id=TRACE.hex())["count"], 4)
                    self.assertEqual(wait_status(url, lambda s: True, traces=True)["pending"], 1)
                with server(root, fmt, env) as url:
                    state = wait_status(url, lambda s: not s["pending"], traces=True)
                    self.assertEqual(state["replayed"], 1)
                    self.assertEqual(traces(url), result)
                    for fields, count in [
                        ({"trace_id": OTHER.hex().upper()}, 2),
                        ({"trace_id": "11"*16}, 0),
                        ({"name": "GET"}, 4),
                        ({"status_code": 0}, 2),
                        ({"min_duration_ns": 33}, 4),
                        ({"start": 10, "end": 12}, 2),
                        ({"name": "GET", "trace_id": TRACE.hex(), "status_code": 2,
                          "where": {"resource.service.name": "storage", "scope.tier": "cold",
                                    "bucket": "photos"}}, 2),
                    ]:
                        self.assertEqual(traces(url, limit=0, **fields)["count"], count, fields)
                    lines = subprocess.check_output(
                        [BINARY, "traces", "GET", "--url", url, "--trace-id", TRACE.hex(),
                         "--min-duration-ns", "80", "--status-code", "2", "--stream", "--limit", "1"],
                        env=env, timeout=10).splitlines()
                    self.assertEqual([json.loads(line) for line in lines[:-1]], [parent]*2)
                    self.assertEqual(json.loads(lines[-1])["count"], 2)
                subprocess.run([BINARY, "verify", root], env=env, check=True, capture_output=True)

    def test_distributed_trace_and_log_correlation(self):
        req = fixture()
        parent = req.resource_spans[0].scope_spans[0].spans[0]
        child = req.resource_spans[0].scope_spans[0].spans[1]
        with tempfile.TemporaryDirectory() as root:
            with server(root, env=dict(local_env(), GS_SEAL_MS="0")) as url:
                for service, span in [("archive", child), ("storage", parent)]:
                    part = ExportTraceServiceRequest()
                    resource = part.resource_spans.add()
                    resource.resource.attributes.add(key="service.name").value.string_value = service
                    resource.scope_spans.add().spans.add().CopyFrom(span)
                    post(url, "/v1/traces", part.SerializeToString())
                    wait_status(url, lambda s: not s["pending"], traces=True)
                logs = log_fixture()
                logs.resource_logs[0].scope_logs[0].log_records[0].trace_id = TRACE
                post(url, "/v1/logs", logs.SerializeToString())
                result = traces(url, trace_id=TRACE.hex())
                self.assertEqual(result["count"], 2)
                self.assertEqual(result["rows"][0]["parentSpanId"], result["rows"][1]["spanId"])
                self.assertEqual(traces(url, trace_id=TRACE.hex(),
                                        where={"resource.service.name": "archive"})["count"], 1)
                self.assertEqual(post(url, "/query", {"signal": "logs", "trace_id": TRACE.hex()})["count"], 1)

    def test_span_columns_and_snapshot(self):
        req = fixture()
        body = req.SerializeToString()
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as root:
                env = dict(local_env(), GS_SEAL_MS="60000")
                with server(root, fmt, env) as url:
                    post(url, "/v1/traces", body)
                    first = traces(url, trace_id=TRACE.hex(), page=True, limit=1)
                    post(url, "/v1/traces", body)
                    live = traces(url)
                with server(root, fmt, env) as url:
                    wait_status(url, lambda s: not s["pending"], traces=True)
                    rest = traces(url, trace_id=TRACE.hex(), page=True, cursor=first["next"])
                    self.assertEqual(first["rows"] + rest["rows"], live["rows"][:2])
                    self.assertEqual(traces(url), live)
                    for filters, expected in [
                        ({"trace_id": TRACE.hex(), "status_code": 2}, 2),
                        ({"trace_id": OTHER.hex(), "status_code": 2}, 0),
                        ({"trace_id": TRACE.hex(), "start": 12}, 2),
                        ({"status_code": 1, "min_duration_ns": 34}, 0),
                        ({"status_code": 0, "name": "GET"}, 2),
                    ]:
                        result = traces(url, limit=0, **filters)
                        self.assertTrue(result["complete"])
                        self.assertEqual(result["count"], expected, filters)
                    root_span, child, other = live["rows"][:3]
                    self.assertNotIn("parentSpanId", root_span)
                    self.assertEqual(child["endTimeUnixNano"], "45")
                    self.assertEqual(other["events"], [])
                    self.assertEqual(other["links"], [])
                    self.assertEqual(other["status"], {"code": 0})

    def test_trace_miss_checks_segment_integrity(self):
        env = dict(local_env(), GS_SEAL_MS="0")
        with tempfile.TemporaryDirectory() as root, server(root, env=env) as url:
            post(url, "/v1/traces", fixture().SerializeToString())
            wait_status(url, lambda s: not s["pending"], traces=True)
            path = Path(root, "traces/1.seg")
            path.write_bytes(path.read_bytes()[:-1])
            result = traces(url, trace_id="ab"*16, limit=0)
            self.assertFalse(result["complete"])
            self.assertEqual(result["missing"], [1])

    def test_shared_budget(self):
        metric = workload(0, 64, False)
        body = fixture().SerializeToString()
        config = dict(local_env(), GS_SEAL_MS="60000", GS_MAX_BYTES=str(len(metric)+len(body)+47))
        with tempfile.TemporaryDirectory() as root, server(root, env=config) as url:
            post(url, "/v1/traces", body)
            with self.assertRaises(HTTPError) as error:
                post(url, "/v1/metrics", metric)
            error.exception.close()
            self.assertEqual(error.exception.code, 503)
            self.assertEqual(traces(url)["count"], 3)

    def test_grpc_and_auth(self):
        with tempfile.TemporaryDirectory() as root:
            port = free_port()
            env = dict(local_env(), GS_GRPC_PORT=port, **token_files(root))
            with server(Path(root) / "store", env=env) as url, grpc.insecure_channel("127.0.0.1:" + port) as channel:
                body = fixture().SerializeToString()
                export = channel.unary_unary(EXPORT)
                with self.assertRaises(grpc.RpcError) as error:
                    export(body, timeout=5)
                self.assertEqual(error.exception.code(), grpc.StatusCode.UNAUTHENTICATED)
                export(body, compression=grpc.Compression.Gzip,
                       metadata=(("authorization", "Bearer " + "I"*32),), timeout=5)
                with self.assertRaises(HTTPError) as error:
                    post(url, "/v1/traces", body, "Q"*32)
                error.exception.close()
                self.assertEqual(error.exception.code, 401)
                self.assertEqual(post(url, "/query", {"signal": "traces"}, "Q"*32)["count"], 3)
                self.assertEqual(wait_status(url, lambda s: True, "Q"*32, traces=True)["accepted"], 1)

    def test_validation(self):
        with tempfile.TemporaryDirectory() as root, server(root) as url:
            for key, value in [("trace_id", bytes(16)), ("span_id", b"bad"), ("parent_span_id", bytes(8)),
                               ("start_time_unix_nano", 0), ("end_time_unix_nano", 9), ("kind", 99)]:
                req = fixture()
                setattr(req.resource_spans[0].scope_spans[0].spans[0], key, value)
                with self.assertRaises(HTTPError) as error:
                    post(url, "/v1/traces", req.SerializeToString())
                error.exception.close()
                self.assertEqual(error.exception.code, 400)
            self.assertEqual(traces(url)["count"], 0)
            for fields in ({"contains": "foo"}, {"min_severity": 1}, {"status_code": 3},
                           {"op": "sum"}, {"trace_id": "11"}):
                with self.assertRaises(HTTPError) as error:
                    traces(url, **fields)
                error.exception.close()
                self.assertEqual(error.exception.code, 400)

    def test_mixed_signals_and_expiry(self):
        with tempfile.TemporaryDirectory() as root:
            env = dict(local_env(), GS_SEAL_MS="0", GS_TRACES_LOCAL_SECONDS="0")
            with server(root, env=env) as url:
                post(url, "/v1/metrics", workload(0, 64, False))
                post(url, "/v1/logs", log_fixture().SerializeToString())
                post(url, "/v1/traces", fixture().SerializeToString())
                wait_status(url, lambda s: s["last"] == 1 and not s["bytes"], traces=True)
                self.assertEqual(traces(url)["count"], 0)
                self.assertEqual(post(url, "/query", {})["count"], 64)
                self.assertEqual(post(url, "/query", {"signal": "logs"})["count"], 4)
                with urlopen(url + "/metrics", timeout=5) as response:
                    self.assertIn(b"gs_traces_accepted_batches_total 1", response.read())

    def test_s3(self):
        with s3() as (env, client), tempfile.TemporaryDirectory() as root:
            config = dict(env, GS_TRACES_LOCAL_SECONDS="0", GS_SEAL_MS="0")
            with server(root, env=config) as url:
                post(url, "/v1/traces", fixture().SerializeToString())
                wait_status(url, lambda s: s["published"] == 1, traces=True)
                self.assertFalse(Path(root, "traces/1.seg").exists())
                self.assertTrue(Path(root, "traces/1.json").exists())
                self.assertEqual(traces(url, trace_id=TRACE.hex())["count"], 2)
            with tempfile.TemporaryDirectory() as fresh, server(fresh, env=env) as url:
                self.assertEqual(traces(url, name="read")["count"], 1)
                client.delete_object(Bucket="metrics", Key="run/traces/1.seg")
                result = traces(url, trace_id=TRACE.hex())
                self.assertFalse(result["complete"])
                self.assertEqual(result["missing"], [1])
