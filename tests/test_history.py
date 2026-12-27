import json
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

from benchmarks.history import bucket
from benchmarks.traces import workload
from tests.support import BINARY, FORMATS, post, server, wait_status
from tests.test_logs import TRACE as LOG_TRACE, fixture as logs
from tests.test_pipeline import batch
from tests.test_traces import TRACE, fixture as traces


def count(url, signal="traces", **filters):
    return post(url, "/query", dict(signal=signal, limit=0, **filters))


class History(unittest.TestCase):
    def test_lookup_and_ranges(self):
        with bucket() as (store, env), tempfile.TemporaryDirectory() as root:
            env["GS_SEAL_MS"] = "0"
            with server(root, env=env) as url:
                for key, data in [("traces", traces().SerializeToString()),
                                  ("logs", logs().SerializeToString()), ("metrics", batch())]:
                    post(url, "/v1/" + key, data)
                    wait_status(url, lambda s: s["published"] == 1, traces=key == "traces", logs=key == "logs")
            with tempfile.TemporaryDirectory() as fresh:
                with server(fresh, env=env) as url:
                    for signal, fields, expected in [
                        ("metrics", {"start": 101}, 2),
                        ("logs", {"min_severity": 17}, 1),
                        ("traces", {"min_duration_ns": 33, "start": 11}, 1),
                        ("traces", {"trace_id": TRACE.hex()}, 2),
                        ("traces", {"status_code": 2}, 1),
                        ("traces", {"status_code": 2, "trace_id": TRACE.hex()}, 1),
                        ("traces", {"status_code": 2, "trace_id": TRACE.hex(), "start": 11}, 0),
                    ]:
                        store.reads.clear()
                        result = count(url, signal, **fields)
                        self.assertTrue(result["complete"])
                        self.assertEqual(result["count"], expected, (signal, fields))
                        self.assertTrue(store.reads)
                        self.assertEqual(len(store.reads), 2 if "status_code" in fields and "start" in fields else 1)
                        for path, size, region in store.reads:
                            self.assertIsNotNone(region)
                            self.assertLess(size, len(store.objects[path]))
                    for signal in ("traces", "logs"):
                        store.reads.clear()
                        result = count(url, signal, trace_id="ab" * 16)
                        self.assertEqual(result["count"], 0)
                        self.assertTrue(result["complete"])
                        self.assertFalse(store.reads)
                    store.ignore = True
                    self.assertEqual(count(url, trace_id=TRACE.hex())["count"], 2)
                    store.ignore = False
                    # A bad frame must not be counted as zero traffic.
                    path = "/bucket/run/traces/1.seg"
                    old = store.objects[path]
                    col = json.loads(store.objects["/bucket/run/traces/1.json"])["columns"]["ids"]
                    at = col["offset"]
                    store.objects[path] = old[:at] + bytes([old[at] ^ 1]) + old[at+1:]
                    result = count(url, trace_id=TRACE.hex())
                    self.assertFalse(result["complete"])
                    self.assertEqual(result["missing"], [1])
                    store.objects[path] = old
                subprocess.run([BINARY, "verify", fresh], check=True, capture_output=True, env=env)

    def test_eviction_between_snapshot_and_read(self):
        uploading, reading, publish, resume = Event(), Event(), Event(), Event()

        class Objects(dict):
            def __setitem__(self, key, data):
                if key.endswith("/logs/2.seg"):
                    uploading.set()
                    publish.wait(5)
                super().__setitem__(key, data)

            def get(self, key):
                if key.endswith("/logs/1.seg"):
                    reading.set()
                    resume.wait(5)
                return super().get(key)

        with bucket() as (store, env), tempfile.TemporaryDirectory() as root:
            store.objects = Objects()
            env.update(GS_SEAL_MS="0", GS_LOGS_LOCAL_SECONDS="0")
            body = logs().SerializeToString()
            with server(root, env=env) as url, ThreadPoolExecutor(1) as pool:
                post(url, "/v1/logs", body)
                wait_status(url, lambda s: s["published"] == 1, logs=True)
                post(url, "/v1/logs", body)
                try:
                    self.assertTrue(uploading.wait(3))
                    scan = pool.submit(count, url, "logs")
                    # The scan has pinned segment two as local. Evict it
                    # while the reader waits for segment one from S3.
                    self.assertTrue(reading.wait(3))
                    publish.set()
                    wait_status(url, lambda s: s["published"] == 2, logs=True)
                    self.assertFalse(Path(root, "logs/2.seg").exists())
                finally:
                    publish.set()
                    resume.set()
                result = scan.result()
                self.assertTrue(result["complete"], result)
                self.assertEqual(result["count"], 8)

    def test_filter_after_live_eviction_and_restart(self):
        with bucket() as (store, env), tempfile.TemporaryDirectory() as root:
            env.update(GS_SEAL_MS="0", GS_LOGS_LOCAL_SECONDS="0")
            for first in (True, False):
                with server(root, env=env) as url:
                    if first:
                        post(url, "/v1/logs", logs().SerializeToString())
                        wait_status(url, lambda s: s["published"] == 1, logs=True)
                    self.assertFalse(Path(root, "logs/1.seg").exists())
                    store.reads.clear()
                    result = count(url, "logs", trace_id="ab" * 16)
                    self.assertTrue(result["complete"])
                    self.assertEqual(result["count"], 0)
                    self.assertFalse(store.reads)
                    result = count(url, "logs", trace_id=LOG_TRACE.hex())
                    self.assertTrue(result["complete"])
                    self.assertEqual(result["count"], 1)
                    self.assertTrue(store.reads)

    def test_consolidation_and_replay(self):
        data, target = workload(20, 1024, True)
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), bucket() as (store, env), tempfile.TemporaryDirectory() as root:
                env["GS_SEAL_MS"] = "60000"
                with server(root, fmt, env) as url:
                    for body in data["traces"]:
                        post(url, "/v1/traces", body)
                    for _ in range(2):
                        post(url, "/v1/logs", logs().SerializeToString())
                    self.assertEqual(len(list(Path(root, "traces").glob("*.wal"))), 1)
                    self.assertEqual(count(url, trace_id=target)["count"], 4)
                with server(root, fmt, env) as url:
                    for k in ("logs", "traces"):
                        wait_status(url, lambda s: s["published"] == 1, logs=k == "logs", traces=k == "traces")
                with tempfile.TemporaryDirectory() as fresh, server(fresh, fmt, env) as url:
                    self.assertEqual(count(url)["count"], 20480)
                    self.assertEqual(count(url, trace_id=target)["count"], 4)
                    self.assertEqual(count(url, "logs", trace_id=LOG_TRACE.hex())["count"], 2)
                    self.assertEqual(len(post(url, "/query", dict(signal="traces", trace_id=target))["rows"]), 4)
                path = "/bucket/run/traces/1.json"
                meta = json.loads(store.objects[path])
                meta["trace_filter"]["checksum"] ^= 1
                store.objects[path] = json.dumps(meta).encode()
                with tempfile.TemporaryDirectory() as fresh, server(fresh, fmt, env) as url:
                    self.assertFalse(count(url, trace_id=target)["complete"])
                # Old manifests without either optimization must remain readable.
                del meta["trace_filter"], meta["columns"]
                store.objects[path] = json.dumps(meta).encode()
                with tempfile.TemporaryDirectory() as fresh, server(fresh, fmt, env) as url:
                    self.assertEqual(count(url, trace_id=target)["count"], 4)

    def test_index_budget_and_cold_recovery(self):
        with bucket() as (store, env), tempfile.TemporaryDirectory() as root:
            env.update(GS_CACHE_BYTES="0",GS_INDEX_BYTES="32",GS_LOCAL_SECONDS="0",GS_SEAL_MS="0")
            for write in (True,False):
                with server(root,env=env) as url:
                    if write:
                        for _ in range(3):
                            post(url,"/v1/logs",logs().SerializeToString())
                    status = wait_status(url,lambda s:s["published"]==3,logs=True)
                    self.assertEqual(status["index_bytes"],32)
                    self.assertEqual(status["cache_bytes"],0)
                    if write:
                        self.assertEqual(status["replayed"],3)
                    store.reads.clear()
                    r = count(url,"logs",trace_id="ab"*16)
                    self.assertTrue(r["complete"])
                    self.assertEqual(r["count"],0)
                    self.assertFalse(store.reads)
                    self.assertEqual(count(url,"logs",trace_id=LOG_TRACE.hex())["count"],3)
                    if not write:
                        Path(root,"logs/1.json").unlink()
                        r = count(url,"logs",trace_id=LOG_TRACE.hex())
                        self.assertFalse(r["complete"])
                        self.assertEqual(r["missing"],[1])

    def test_crash_after_remote_marker(self):
        with bucket() as (store, env), tempfile.TemporaryDirectory() as root:
            env.update(GS_SEAL_MS="0")
            with server(root,env=env) as url:
                for _ in range(8):
                    post(url,"/v1/metrics",batch())
                wait_status(url,lambda s:s["published"]==8)
            Path(root,"published").write_text("0")
            writes = []

            class Track(dict):
                def __setitem__(self,key,value):
                    writes.append(key)
                    super().__setitem__(key,value)

            store.objects = Track(store.objects)
            with server(root,env=env) as url:
                wait_status(url,lambda s:s["published"]==8)
                self.assertEqual(writes,[])
                self.assertEqual(count(url,"metrics")["count"],24)

    def test_partial_publication(self):
        with bucket() as (store, env), tempfile.TemporaryDirectory() as root:
            env.update(GS_SEAL_MS="0", GS_LOCAL_SECONDS="0")
            store.fail_put.update(("/bucket/run/1.seg", "/bucket/run/3.json"))
            with server(root, env=env) as url:
                for _ in range(5):
                    post(url, "/v1/metrics", batch())
                wait_status(url, lambda s: s["last"] == 5 and not s["pending"])
                store.fail_put.remove("/bucket/run/1.seg")
                wait_status(url, lambda s: s["published"] == 2)
                self.assertEqual(store.objects["/bucket/run/HEAD"], b"2")
                self.assertIn("/bucket/run/3.seg", store.objects)
                self.assertTrue(Path(root, "3.seg").exists())
                self.assertEqual(count(url, "metrics")["count"], 15)
                store.fail_put.clear()
                wait_status(url, lambda s: s["published"] == 5)
                self.assertEqual(count(url, "metrics")["count"], 15)
