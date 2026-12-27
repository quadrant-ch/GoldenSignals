import json
import signal
import socket
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.client import HTTPConnection
from pathlib import Path
from threading import Event
from time import monotonic, sleep
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

import grpc

from benchmarks.compare import workload
from benchmarks.ingest import token_files
from benchmarks.operations import remote_store
from tests.support import BINARY, FORMATS, local_env, post, s3, server_process, wait_status

EXPORT = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export"


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return str(sock.getsockname()[1])


class Operations(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.data = self.root / "data"
        self.env = local_env()
        self.payload = workload(0, 64, False)

    def command(self, *args, success=True):
        result = subprocess.run([BINARY, *args], env=self.env, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0 if success else 1, result.stderr)
        return result.stdout

    def test_version(self):
        self.assertEqual(self.command("--version").strip(), b"0.0.1")

    def test_grpc_export_limit(self):
        port = free_port()
        self.env["GS_GRPC_PORT"] = port
        with server_process(self.data, env=self.env) as (url, _):
            with grpc.insecure_channel("127.0.0.1:" + port) as channel:
                export = channel.unary_unary(EXPORT)
                with self.assertRaises(grpc.RpcError) as error:
                    export(self.payload * (4194304 // len(self.payload) + 1), timeout=5, wait_for_ready=True)
                self.assertEqual(error.exception.code(), grpc.StatusCode.RESOURCE_EXHAUSTED)
                export(self.payload, timeout=5)
                self.assertEqual(post(url, "/query", {"limit": 0})["count"], 64)

    def test_config(self):
        path = self.root / "config.json"
        self.env["GS_CONFIG"] = str(path)
        for bad in ('{"GS_UNKNOWN":0}', '{"GS_MAX_BYTES":"8"}', '{"GS_MAX_BYTES":0}',
                    '{"GS_SEAL_MS":1,"GS_SEAL_MS":2}', '{}{}', '{"GS_GRPC_PORT":65536}',
                    '{"GS_S3_URL":"http://"}', '{"GS_QUERY_TOKEN_FILE":"missing"}'):
            path.write_text(bad)
            self.command("check-config", success=False)
        path.write_text('{"GS_MAX_BYTES":0}')
        self.env["GS_MAX_BYTES"] = "1024"
        self.command("check-config")

    def test_require_separate_tokens(self):
        path = self.root / "key"
        path.write_text("A"*32)
        self.env["GS_QUERY_TOKEN_FILE"] = str(path)
        self.command("check-config", success=False)
        self.env["GS_INGEST_TOKEN_FILE"] = str(path)
        self.command("check-config", success=False)

    def test_auth_and_shutdown(self):
        port = free_port()
        config = {"GS_GRPC_PORT": int(port), "GS_SEAL_MS": 60000}
        for role in ("INGEST", "QUERY"):
            path = self.root / role
            path.write_text(role[0] * 32 + "\n")
            config[f"GS_{role}_TOKEN_FILE"] = str(path)
        path = self.root / "config.json"
        path.write_text(json.dumps(config))
        self.env["GS_CONFIG"] = str(path)
        self.command("check-config")
        ingest, query = "Bearer " + "I"*32, "Bearer " + "Q"*32

        def call(path, key="", body=None):
            headers = {"Authorization": key, "Content-Type": "application/x-protobuf"}
            with urlopen(Request(url + path, body, headers), timeout=4) as response:
                return response.read()

        with server_process(self.data, env=self.env) as (url, proc):
            call("/healthz")
            call("/readyz")
            for route, key in (("/query", ingest), ("/status", ""), ("/metrics", ingest),
                               ("/v1/metrics", query)):
                with self.assertRaises(HTTPError) as error:
                    call(route, key, self.payload)
                self.assertEqual(error.exception.code, 401)
                error.exception.close()
            with closing(HTTPConnection(urlsplit(url).netloc, timeout=4)) as conn:
                conn.putrequest("GET", "/status")
                conn.putheader("Authorization", query)
                conn.putheader("authorization", ingest)
                conn.endheaders()
                with conn.getresponse() as response:
                    self.assertEqual(response.status, 401)
            call("/v1/metrics", ingest, self.payload)
            with grpc.insecure_channel("127.0.0.1:" + port) as channel:
                export = channel.unary_unary(EXPORT)
                with self.assertRaises(grpc.RpcError) as error:
                    export(self.payload, metadata=(("authorization", query),), timeout=4)
                self.assertEqual(error.exception.code(), grpc.StatusCode.UNAUTHENTICATED)
                with self.assertRaises(grpc.RpcError) as error:
                    export(self.payload, metadata=(("authorization", ingest),
                                                   ("authorization", query)), timeout=4)
                self.assertEqual(error.exception.code(), grpc.StatusCode.UNAUTHENTICATED)
                export(self.payload, metadata=(("authorization", ingest),), timeout=4)
                self.assertIn(b"gs_accepted_batches_total 2\n", call("/metrics", query))
                self.assertTrue(json.loads(call("/status", query))["pending"])
                self.command("query", url)
                self.command("verify", self.data, success=False)
                proc.terminate()
                self.assertEqual(proc.wait(9), 0)
        self.assertFalse(list(self.data.glob("*.wal")))
        self.command("verify", self.data)
        with server_process(self.data, env=self.env) as (url, proc):
            self.command("query", url, "--stream")
            proc.send_signal(signal.SIGINT)
            self.assertEqual(proc.wait(9), 0)

    def test_authenticated_crash_replay(self):
        self.env.update(token_files(self.root), GS_SEAL_MS="60000")
        for cycle in range(4):
            with server_process(self.data, env=self.env) as (url, _):
                wait_status(url, lambda s: not s["pending"], "Q"*32)
                for i in range(3):
                    post(url, "/v1/metrics", workload(3*cycle+i, 64, True), "I"*32)
                # Exiting the fixture sends SIGKILL before the last WAL seals.
                self.assertTrue(wait_status(url, lambda s: True, "Q"*32)["pending"])
        with server_process(self.data, env=self.env) as (url, _):
            status = wait_status(url, lambda s: not s["pending"], "Q"*32)
            self.assertEqual(status["replayed"], 1)
            result = post(url, "/query", {"limit": 0}, "Q"*32)
            self.assertTrue(result["complete"])
            self.assertEqual(result["count"], 4*3*64)
        self.command("verify", self.data)

    def test_exports_during_remote_scan(self):
        with remote_store(self.data, 1) as (env, http), ThreadPoolExecutor(1) as pool:
            env.update(token_files(self.root), GS_SEAL_MS="60000")
            with server_process(self.data, env=env) as (url, _):
                gate = Event()
                http.stall = gate
                pending = pool.submit(post, url, "/query", {"limit": 0}, "Q"*32)
                try:
                    deadline = monotonic() + 2
                    while not http.reads and monotonic() < deadline:
                        sleep(0.005)
                    self.assertTrue(http.reads)
                    for _ in range(12):
                        post(url, "/v1/metrics", self.payload, "I"*32)
                    for token, status in [("I"*32, 401), ("Q"*32, 503)]:
                        with self.assertRaises(HTTPError) as error:
                            post(url, "/query", {"signal": "logs"}, token)
                        with error.exception as response:
                            self.assertEqual(response.code, status)
                            if status == 503:
                                self.assertEqual(response.headers["Retry-After"], "1")
                    self.assertFalse(pending.done())
                finally:
                    http.stall = None
                    gate.set()
                self.assertFalse(pending.result(timeout=6)["complete"])
                self.assertEqual(post(url, "/query", {"limit": 0}, "Q"*32)["count"], 13*64)

    def test_remote_deadline_and_reconnect(self):
        with remote_store(self.data, 3) as (env, http), server_process(self.data, env=env) as (url, _):
            self.assertEqual(post(url, "/query", {"limit": 0})["count"], 192)
            self.assertEqual(http.connections, 1)
            gate = Event()
            http.stall = gate
            try:
                start = monotonic()
                result = post(url, "/query", {"limit": 0})
                self.assertLess(monotonic() - start, 7)
                self.assertFalse(result["complete"])
                self.assertIn(1, result["missing"])
            finally:
                http.stall = None
                gate.set()
            result = post(url, "/query", {"limit": 0})
            self.assertTrue(result["complete"])
            self.assertEqual(result["count"], 192)

    def test_verify(self):
        for fmt in FORMATS:
            store = self.root / fmt
            with server_process(store, fmt, self.env) as (url, proc):
                post(url, "/v1/metrics", self.payload)
                wait_status(url, lambda s: not s["pending"])
            self.command("verify", store)
            segment = store / "1.seg"
            segment.write_bytes(segment.read_bytes()[:-1])
            before = {p.relative_to(store): p.read_bytes() for p in store.rglob("*") if p.is_file()}
            self.command("verify", store, success=False)
            self.assertEqual(before, {p.relative_to(store): p.read_bytes() for p in store.rglob("*") if p.is_file()})

    def test_verify_wal(self):
        self.env["GS_SEAL_MS"] = "60000"
        with server_process(self.data, env=self.env) as (url, _):
            post(url, "/v1/metrics", self.payload)
        self.command("verify", self.data)
        with (self.data / "1.wal").open("ab") as wal:
            wal.write(b"\0")
        self.command("verify", self.data, success=False)

    def test_verify_rollup(self):
        from tests.test_retention import gauges

        self.env["GS_LOCAL_STEP_SECONDS"] = "10"
        with server_process(self.data, env=self.env) as (url, _):
            post(url, "/v1/metrics", gauges())
            wait_status(url, lambda s: s["compacted"] == 1)
        self.command("verify", self.data)

    def test_verify_remote(self):
        with s3() as (env, client):
            self.env = env
            with server_process(self.data, env=env) as (url, _):
                post(url, "/v1/metrics", self.payload)
                wait_status(url, lambda s: s["published"] == 1)
            self.command("verify", self.data)
            client.delete_object(Bucket="metrics", Key="run/1.seg")
            self.command("verify", self.data, success=False)
