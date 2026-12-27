import gzip
import json
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import grpc
from google.protobuf.json_format import MessageToDict
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest

from benchmarks.compare import workload
from benchmarks.ingest import token_files
from tests.support import BINARY, FORMATS, local_env, post, s3, server, wait_status
from tests.test_operations import free_port

EXPORT = "/opentelemetry.proto.collector.logs.v1.LogsService/Export"
TRACE = bytes.fromhex("abcdef0123456789"*2)


def fixture():
    request = ExportLogsServiceRequest()
    resource = request.resource_logs.add(schema_url="https://example.org/resource")
    resource.resource.attributes.add(key="service.name").value.string_value = "storage"
    scope = resource.scope_logs.add(schema_url="https://example.org/scope")
    scope.scope.name = "example"
    scope.scope.attributes.add(key="tier").value.string_value = "hot"
    records = scope.log_records
    first = records.add(time_unix_nano=10, observed_time_unix_nano=12,
                        severity_number=17, severity_text="ERROR", flags=257,
                        trace_id=TRACE, span_id=b"b"*8, dropped_attributes_count=3,
                        event_name="bucket.error")
    first.body.string_value = 'write "failed"\nretry'
    first.attributes.add(key="bucket").value.string_value = "photos"
    second = records.add(observed_time_unix_nano=15, severity_number=9)
    second.body.kvlist_value.values.add(key="size").value.int_value = 42
    second.attributes.add(key="bucket").value.string_value = "files"
    records.add().body.bytes_value = b"abc"
    records.add(time_unix_nano=22)
    return request


def logs(url, **fields):
    return post(url, "/query", dict(signal="logs", **fields))


def wait_logs(url, condition):
    return wait_status(url, condition, logs=True)


class Logs(unittest.TestCase):
    def test_raw_attribute_matches(self):
        req = fixture()
        records = req.resource_logs[0].scope_logs[0].log_records
        records[0].attributes.add(key="resource.service.name").value.string_value = "override"
        records[0].attributes.add(key="scope.tier").value.string_value = "cold"
        records[1].attributes.add(key="note").value.string_value = 'a"b\nc'
        records[2].attributes.add(key="note").value.string_value = ""
        records[2].attributes.add(key="size").value.int_value = 42
        records[3].attributes.add(key="other").value.string_value = "photos"
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as root:
                with server(root, fmt, dict(local_env(), GS_SEAL_MS="0")) as url:
                    post(url, "/v1/logs", req.SerializeToString())
                    wait_logs(url, lambda s: not s["pending"])
                    for where, count in [
                        ({"resource.service.name": "storage", "scope.tier": "hot"}, 4),
                        ({"resource.service.name": "override", "scope.tier": "cold"}, 1),
                        ({"resource.service.name": "storage", "bucket": "photos"}, 1),
                        ({"bucket": "photos"}, 1),
                        ({"bucket": "photo"}, 0),
                        ({"note": 'a"b\nc'}, 1),
                        ({"note": ""}, 1),
                        ({"size": "42"}, 1),
                    ]:
                        result = logs(url, where=where)
                        self.assertEqual(result["count"], count, where)
                        self.assertEqual(len(result["rows"]), count, where)

    def test_filtered_pages_skip_unrelated_segments(self):
        req = fixture()
        record = req.resource_logs[0].scope_logs[0].log_records[0]
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as root:
                with server(root, fmt, dict(local_env(), GS_SEAL_MS="0")) as url:
                    for stamp, bucket in enumerate(["target", "other", "target"], 1):
                        record.time_unix_nano = stamp
                        record.attributes[0].value.string_value = bucket
                        post(url, "/v1/logs", req.SerializeToString())
                        wait_logs(url, lambda s: not s["pending"])
                    fields = dict(where={"bucket": "target"}, limit=1, page=True)
                    first = logs(url, **fields)
                    second = logs(url, cursor=first["next"], **fields)
                    self.assertEqual(first["rows"][0]["time"], 1)
                    self.assertEqual(second["rows"][0]["time"], 3)
                    self.assertEqual(logs(url, where=fields["where"], limit=0)["count"], 2)

    def test_formats_and_replay(self):
        req = fixture()
        doc = MessageToDict(req, use_integers_for_enums=True)
        record = doc["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]
        record.update(traceId=TRACE.hex(), spanId=(b"b"*8).hex())
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as root:
                env = dict(local_env(), GS_SEAL_MS="60000", GS_LOCAL_STEP_SECONDS="10")
                with server(root, fmt, env) as url:
                    post(url, "/v1/metrics", workload(0, 64, False))
                    post(url, "/v1/logs", req.SerializeToString())
                    request = Request(url + "/v1/logs", gzip.compress(json.dumps(doc).encode()),
                                      {"Content-Type": "application/json", "Content-Encoding": "gzip"})
                    with urlopen(request, timeout=5) as res:
                        self.assertEqual(json.load(res), {})
                    self.assertEqual(post(url, "/query", {"limit": 0})["count"], 64)
                    result = logs(url)
                    self.assertEqual(result["count"], 8)
                    rows = result["rows"]
                    self.assertEqual(rows[:4], rows[4:])
                    self.assertEqual(rows[0]["severityNumber"], 17)
                    self.assertEqual(rows[0]["eventName"], "bucket.error")
                    self.assertEqual(rows[0]["flags"], 257)
                    self.assertEqual(rows[0]["traceId"], TRACE.hex())
                    self.assertEqual(rows[1]["time"], 15)
                    self.assertEqual(rows[1]["body"]["kvlistValue"]["values"][0]["value"]["intValue"], "42")
                    self.assertEqual(rows[2]["body"]["bytesValue"], "YWJj")
                    self.assertIsNone(rows[3]["body"])
                    self.assertEqual(logs(url, limit=0, min_severity=17)["count"], 2)
                    self.assertEqual(logs(url, contains='"failed"\n')["count"], 2)
                    self.assertEqual(logs(url, trace_id=TRACE.hex().upper())["count"], 2)
                    self.assertEqual(wait_logs(url, lambda s: True)["pending"], 1)
                with server(root, fmt, env) as url:
                    state = wait_logs(url, lambda s: not s["pending"])
                    self.assertEqual(state["replayed"], 1)
                    self.assertEqual(logs(url), result)
                    self.assertEqual(logs(url, start=10, end=15, limit=0)["count"], 2)
                    self.assertEqual(logs(url, min_severity=10, limit=0)["count"], 2)
                    self.assertEqual(logs(url, contains="failed", limit=0)["count"], 2)
                    self.assertEqual(logs(url, where={"resource.service.name": "storage",
                                                     "scope.tier": "hot", "bucket": "files"})["count"], 2)
                    output = subprocess.check_output([BINARY, "logs", "--url", url, "--stream",
                                                      "--trace-id", TRACE.hex(), "--min-severity", "12",
                                                      "--contains", "failed", "--limit", "1"], env=env, timeout=10)
                    self.assertEqual([json.loads(line) for line in output.splitlines()[:-1]], [rows[0]]*2)
                subprocess.run([BINARY, "verify", root], env=env, check=True, capture_output=True)

    def test_rpc_and_auth(self):
        with tempfile.TemporaryDirectory() as root:
            port = free_port()
            env = dict(local_env(), GS_GRPC_PORT=port, **token_files(root))
            with server(Path(root) / "data", env=env) as url, grpc.insecure_channel("127.0.0.1:" + port) as channel:
                payload = fixture().SerializeToString()
                export = channel.unary_unary(EXPORT)
                with self.assertRaises(grpc.RpcError) as error:
                    export(payload, timeout=5)
                self.assertEqual(error.exception.code(), grpc.StatusCode.UNAUTHENTICATED)
                export(payload, timeout=5, compression=grpc.Compression.Gzip,
                       metadata=(("authorization", "Bearer " + "I"*32),))
                with self.assertRaises(HTTPError) as error:
                    post(url, "/v1/logs", payload, "Q"*32)
                error.exception.close()
                self.assertEqual(error.exception.code, 401)
                self.assertEqual(post(url, "/query", {"signal": "logs"}, "Q"*32)["count"], 4)

    def test_budget(self):
        metric = workload(0, 64, False)
        body = fixture().SerializeToString()
        env = dict(local_env(), GS_MAX_BYTES=str(len(metric)+len(body)+47), GS_SEAL_MS="60000")
        with tempfile.TemporaryDirectory() as root, server(root, env=env) as url:
            def send(item):
                try:
                    post(url, *item)
                    return 200
                except HTTPError as error:
                    error.close()
                    return error.code
            with ThreadPoolExecutor(2) as pool:
                codes = pool.map(send, [("/v1/metrics", metric), ("/v1/logs", body)])
                self.assertEqual(sorted(codes), [200, 503])
            self.assertIn((post(url, "/query", {"limit": 0})["count"], logs(url)["count"]), [(64, 0), (0, 4)])

    def test_s3_and_expiry(self):
        with s3() as (env, client), tempfile.TemporaryDirectory() as root:
            config = dict(env, GS_LOGS_LOCAL_SECONDS="0", GS_SEAL_MS="0")
            with server(root, env=config) as url:
                post(url, "/v1/metrics", workload(0, 64, False))
                post(url, "/v1/logs", fixture().SerializeToString())
                wait_status(url, lambda s: s["published"] == 1)
                wait_logs(url, lambda s: s["published"] == 1)
                self.assertTrue(Path(root, "1.seg").exists())
                self.assertFalse(Path(root, "logs/1.seg").exists())
                self.assertEqual(logs(url, contains="failed")["count"], 1)
            with tempfile.TemporaryDirectory() as fresh, server(fresh, env=env) as url:
                self.assertEqual(logs(url)["count"], 4)
                client.delete_object(Bucket="metrics", Key="run/logs/1.seg")
                self.assertEqual(logs(url)["missing"], [1])
                self.assertTrue(post(url, "/query", {})["complete"])
            with server(root, env=dict(config, GS_LOGS_S3_SECONDS="1")) as url:
                wait_logs(url, lambda s: s["expired_through"] == 1)
                self.assertEqual(logs(url)["count"], 0)
                self.assertEqual(post(url, "/query", {"limit": 0})["count"], 64)

    def test_independent_local_expiry(self):
        env = dict(local_env(), GS_LOGS_LOCAL_SECONDS="0", GS_SEAL_MS="0")
        with tempfile.TemporaryDirectory() as root, server(root, env=env) as url:
            post(url, "/v1/metrics", workload(0, 64, False))
            post(url, "/v1/logs", fixture().SerializeToString())
            wait_logs(url, lambda s: s["last"] == 1 and not s["bytes"])
            self.assertEqual(logs(url)["count"], 0)
            self.assertEqual(post(url, "/query", {"limit": 0})["count"], 64)

    def test_selective_scan(self):
        env = dict(local_env(), GS_SEAL_MS="0")
        with tempfile.TemporaryDirectory() as root, server(root, env=env) as url:
            for i in range(3):
                req = fixture()
                if i == 1:
                    req.resource_logs[0].scope_logs[0].log_records[0].trace_id = b"c"*16
                post(url, "/v1/logs", req.SerializeToString())
            wait_logs(url, lambda s: s["last"] == 3 and not s["pending"])
            self.assertEqual(logs(url, limit=0, where={"bucket": "files"})["count"], 3)
            self.assertEqual(logs(url, limit=1, trace_id=TRACE.hex())["count"], 2)
            self.assertEqual(logs(url, trace_id="ff"*16)["count"], 0)
            self.assertEqual(logs(url, min_severity=17, contains="failed")["count"], 3)
            with urlopen(url + "/metrics", timeout=5) as response:
                self.assertIn(b"gs_logs_accepted_batches_total 3\n", response.read())

    def test_validation(self):
        with tempfile.TemporaryDirectory() as root, server(root) as url:
            bad = fixture()
            bad.resource_logs[0].scope_logs[0].log_records[-1].trace_id = b"bad"
            for path, body in [("/v1/logs", bad.SerializeToString()), ("/v1/logs", b"\xff"),
                               ("/query", {"signal": "logs", "op": "sum", "name": "x"}),
                               ("/query", {"signal": "logs", "min_severity": 25}),
                               ("/query", {"contains": "bad"})]:
                with self.assertRaises(HTTPError) as error:
                    post(url, path, body)
                self.assertEqual(error.exception.code, 400)
                error.exception.close()
            self.assertEqual(logs(url)["count"], 0)
