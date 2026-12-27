import json
import tempfile
import time
import unittest
from pathlib import Path

from benchmarks.compare import ExportMetricsServiceRequest
from tests.support import FORMATS, local_env, post, s3, server, wait_status

SECOND = 10**9


def gauges(n=1000):
    req = ExportMetricsServiceRequest()
    metrics = req.resource_metrics.add().scope_metrics.add().metrics
    gauge = metrics.add(name="temperature").gauge
    for i in range(n):
        gauge.data_points.add(time_unix_nano=100*SECOND+i*1000000, as_double=i/7)
    counter = metrics.add(name="requests").sum
    counter.is_monotonic = True
    counter.aggregation_temporality = 2
    for i in range(2):
        counter.data_points.add(time_unix_nano=(100+i)*SECOND, as_int=i)
    return req.SerializeToString()


class Retention(unittest.TestCase):
    def test_interrupted_local_expiry(self):
        with tempfile.TemporaryDirectory() as root:
            with server(root, env=dict(local_env(), GS_SEAL_MS="0")) as url:
                for _ in range(2):
                    post(url, "/v1/metrics", gauges(10))
                wait_status(url, lambda s: s["last"] == 2 and not s["pending"])
            Path(root,"expiring").write_text(json.dumps(["1.seg","2.seg"]))
            Path(root,"1.json").unlink()
            with server(root) as url:
                self.assertEqual(post(url,"/query",{"limit":0})["count"],12)
                self.assertFalse(Path(root,"expiring").exists())
                self.assertFalse(Path(root,"1.seg").exists())
                self.assertTrue(Path(root,"2.seg").exists())

    def test_rollup_skips_damaged_segment(self):
        with tempfile.TemporaryDirectory() as root:
            with server(root, env=dict(local_env(), GS_SEAL_MS="0")) as url:
                for _ in range(2):
                    post(url, "/v1/metrics", gauges())
                wait_status(url, lambda s: s["last"] == 2 and not s["pending"])
            path = Path(root, "1.seg")
            data = path.read_bytes()
            path.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
            with server(root, env=dict(local_env(), GS_LOCAL_STEP_SECONDS="10")) as url:
                status = wait_status(url, lambda s: s["compacted"] == 1)
                self.assertGreater(status["maintenance_errors"], 0)
                self.assertTrue(Path(root, "2.roll").exists())
                self.assertTrue(path.exists())

    def test_compaction(self):
        for fmt in FORMATS:
            env = dict(local_env(), GS_LOCAL_STEP_SECONDS="10", GS_SEAL_MS="0")
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as d:
                with server(d, fmt, env) as url:
                    for n in (1000, 500):
                        post(url, "/v1/metrics", gauges(n))
                    wait_status(url, lambda s: s["compacted"] == 2)
                self.assertFalse(Path(d, "1.seg").exists())
                with server(d, fmt) as url:
                    for op in ("metrics", "attributes"):
                        result = post(url, "/query", dict(name="temperature", op=op))
                        self.assertEqual(result["count"], 1500, result)
                    values = [i/7 for n in (1000, 500) for i in range(n)]
                    for op, value in (("avg", sum(values)/1500), ("sum", sum(values)),
                                      ("min", 0), ("max", max(values))):
                        result = post(url, "/query", dict(name="temperature", op=op))
                        self.assertTrue(result["complete"], result)
                        self.assertEqual(result["count"], 1500)
                        self.assertAlmostEqual(result["rows"][0]["value"], value)
                    result = post(url, "/query", dict(name="temperature"))
                    self.assertFalse(result["complete"])
                    self.assertEqual(result["resolution_ns"], 10*SECOND)
                    self.assertEqual(result["rows"][0]["value"]["count"], 1000)
                    result = post(url, "/query", dict(name="temperature", op="avg", start=100*SECOND+1))
                    self.assertFalse(result["complete"])
                    result = post(url, "/query", dict(name="requests"))
                    self.assertEqual([r["value"] for r in result["rows"]], [0, 1, 0, 1])

    def test_tiers(self):
        with s3() as (env, client), tempfile.TemporaryDirectory() as d:
            env = dict(env, GS_S3_URL=env["GS_S3_URL"] + self._testMethodName)
            config = dict(env, GS_LOCAL_STEP_SECONDS="10")
            with server(d, env=config) as url:
                post(url, "/v1/metrics", gauges())
                wait_status(url, lambda s: s["compacted"] == 1)
                result = post(url, "/query", dict(name="temperature", op="avg", step=10*SECOND))
                self.assertEqual(result["resolution_ns"], 10*SECOND)
                result = post(url, "/query", dict(name="temperature"))
                self.assertTrue(result["complete"])
                self.assertEqual(result["count"], 1000)
            with server(d, env=dict(env, GS_S3_STEP_SECONDS="5")) as url:
                wait_status(url, lambda s: s["compacted"] == 1)
            with tempfile.TemporaryDirectory() as fresh, server(fresh, env=env) as url:
                result = post(url, "/query", dict(name="temperature", op="avg"))
                self.assertTrue(result["complete"], result)
                self.assertEqual(result["resolution_ns"], 5*SECOND)
                self.assertAlmostEqual(result["rows"][0]["value"], 999/14)

    def test_remote_retention(self):
        with s3() as (env, client), tempfile.TemporaryDirectory() as d:
            env = dict(env, GS_S3_URL=env["GS_S3_URL"] + self._testMethodName)
            config = dict(env, GS_LOCAL_SECONDS="0", GS_S3_SECONDS="1")
            with server(d, env=config) as url:
                post(url, "/v1/metrics", gauges())
                wait_status(url, lambda s: s["expired_through"] == 1)
                self.wait_cleanup(d)
                prefix = "run" + self._testMethodName + "/"
                keys = client.list_objects_v2(Bucket="metrics", Prefix=prefix)["Contents"]
                self.assertEqual({x["Key"] for x in keys}, {prefix+"HEAD", prefix+"FLOOR"})
                self.assertEqual(post(url, "/query", {})["count"], 0)
            with tempfile.TemporaryDirectory() as fresh, server(fresh, env=env) as url:
                self.assertEqual(post(url, "/query", {})["count"], 0)
                post(url, "/v1/metrics", gauges())
                wait_status(url, lambda s: s["published"] == 2)

    def test_repeated_headers_and_annotations(self):
        with tempfile.TemporaryDirectory() as d:
            env = dict(local_env(), GS_LOCAL_STEP_SECONDS="10", GS_SEAL_MS="60000")
            with server(d, env=env) as url:
                for i in range(16):
                    req = ExportMetricsServiceRequest.FromString(gauges(200))
                    metrics = req.resource_metrics[0].scope_metrics[0].metrics
                    del metrics[1]
                    if i == 0:
                        metrics[0].gauge.data_points.add(time_unix_nano=101*SECOND, flags=1)
                    post(url, "/v1/metrics", req.SerializeToString())
                wait_status(url, lambda s: s["compacted"] == 1)
                result = post(url, "/query", {"name": "temperature"})
                self.assertEqual(result["rows"][0]["value"]["count"], 3200)
                self.assertEqual(result["rows"][1]["flags"], 1)
                self.assertIsNone(result["rows"][1]["value"])
                self.assertAlmostEqual(post(url, "/query", dict(name="temperature", op="avg"))["rows"][0]["value"], 199/14)

    def test_restart_after_replacement(self):
        with tempfile.TemporaryDirectory() as d:
            with server(d, env=dict(local_env(), GS_LOCAL_RAW_SECONDS="3600", GS_LOCAL_STEP_SECONDS="10")) as url:
                post(url, "/v1/metrics", gauges())
                wait_status(url, lambda s: not s["pending"])
                raw = Path(d, "1.seg").read_bytes()
            # An interruption before manifest replacement leaves an unused output.
            Path(d, "1.roll").write_bytes(b"unused")
            with server(d, env=dict(local_env(), GS_LOCAL_STEP_SECONDS="10")) as url:
                wait_status(url, lambda s: s["compacted"] == 1)
            # An interruption after replacement can leave the old segment.
            Path(d, "1.seg").write_bytes(raw)
            with server(d) as url:
                self.assertFalse(Path(d, "1.seg").exists())
                self.assertAlmostEqual(post(url, "/query", dict(name="temperature", op="avg"))["rows"][0]["value"], 999/14)
                Path(d, "1.roll").write_bytes(b"damaged")
                self.assertFalse(post(url, "/query", {"limit": 0})["complete"])

    def test_lossless_group_and_interrupted_cleanup(self):
        from benchmarks.compare import workload
        with tempfile.TemporaryDirectory() as d:
            env = dict(local_env(), GS_SEAL_MS="0")
            with server(d, env=env) as url:
                for i in range(4):
                    post(url, "/v1/metrics", workload(i, 256, False))
                wait_status(url, lambda s: not s["pending"])
                rows = post(url, "/query", {"limit": 1024})["rows"]
                page = post(url, "/query", {"page": True, "limit": 800})
            old = {p.name: p.read_bytes() for p in Path(d).iterdir() if p.is_file() and p.name != "4.json"}
            with server(d, env=dict(env, GS_COMPACT_SEGMENTS="4")) as url:
                wait_status(url, lambda s: s["compacted"] == 1)
                self.assertEqual(post(url, "/query", {"limit": 1024})["rows"], rows)
                self.assertFalse(post(url, "/query", {"page": True, "cursor": page["next"]})["complete"])
                page = post(url, "/query", {"page": True, "limit": 800})
                rest = post(url, "/query", {"page": True, "cursor": page["next"]})
                self.assertEqual(page["rows"] + rest["rows"], rows)
            for name, data in old.items():
                Path(d, name).write_bytes(data)
            with server(d) as url:
                self.assertEqual(post(url, "/query", {"limit": 1024})["rows"], rows)
                self.assertEqual({p.name for p in Path(d).iterdir()}, {"mode", "4.roll", "4.json", "logs", "traces", "profiles"})

    def test_sparse_gauges(self):
        env = dict(local_env(), GS_LOCAL_STEP_SECONDS="60", GS_COMPACT_SEGMENTS="8", GS_SEAL_MS="0")
        with tempfile.TemporaryDirectory() as d, server(d, env=env) as url:
            for i in range(8):
                req = ExportMetricsServiceRequest()
                gauge = req.resource_metrics.add().scope_metrics.add().metrics.add(name="size").gauge
                gauge.data_points.add(time_unix_nano=(60+i)*SECOND, as_int=i)
                post(url, "/v1/metrics", req.SerializeToString())
            wait_status(url, lambda s: s["compacted"] == 1)
            result = post(url, "/query", {"name": "size", "op": "avg"})
            self.assertEqual(result["rows"], [{"value": 3.5}])
            self.assertEqual(result["count"], 8)

    def test_expire_contiguous_prefix_across_batches(self):
        with s3() as (env, client), tempfile.TemporaryDirectory() as d:
            prefix = "expiry-batches/"
            config = dict(env, GS_S3_URL=env["GS_S3_URL"].removesuffix("run") + prefix[:-1],
                          GS_SEAL_MS="0", GS_LOCAL_SECONDS="0")
            with server(d, env=config) as url:
                for _ in range(36):
                    post(url, "/v1/metrics", gauges(1))
                wait_status(url, lambda s: s["published"] == 36)
            # More eligible segments than one cleanup journal can cover.
            # A recent segment must also protect an older one behind it.
            for i in range(1, 37):
                path = Path(d, f"{i}.json")
                meta = json.loads(path.read_bytes())
                meta["sealed"] = int(time.time()) if i == 35 else 1
                path.write_text(json.dumps(meta))
            with server(d, env=dict(config, GS_S3_SECONDS="60")) as url:
                wait_status(url, lambda s: s["expired_through"] >= 34)
                self.wait_cleanup(d)
                self.assertEqual(post(url, "/query", {})["count"], 6)
                objects = client.list_objects_v2(Bucket="metrics", Prefix=prefix)["Contents"]
                self.assertEqual({o["Key"].removeprefix(prefix) for o in objects},
                                 {"HEAD", "FLOOR", "35.seg", "35.json", "36.seg", "36.json"})
            with tempfile.TemporaryDirectory() as fresh, server(fresh, env=config) as url:
                self.assertEqual(post(url, "/query", {})["count"], 6)

    def wait_cleanup(self, directory):
        deadline = time.monotonic() + 5
        while Path(directory, "cleanup").exists():
            if time.monotonic() >= deadline:
                self.fail("remote cleanup did not finish")
            time.sleep(.02)

    def test_restart_during_remote_cleanup_preserves_local_history(self):
        with s3() as (env, client), tempfile.TemporaryDirectory() as d:
            prefix = "resume-batch/"
            config = dict(env, GS_S3_URL=env["GS_S3_URL"].removesuffix("run") + prefix[:-1],
                          GS_SEAL_MS="0")
            with server(d, env=config) as url:
                for _ in range(3):
                    post(url, "/v1/metrics", gauges(1))
                wait_status(url, lambda s: s["published"] == 3)
            # Simulate a crash after advancing both markers and deleting one body.
            client.put_object(Bucket="metrics", Key=prefix+"FLOOR", Body=b"2")
            client.delete_object(Bucket="metrics", Key=prefix+"1.seg")
            Path(d, "floor").write_text("2")
            Path(d, "cleanup").write_text("1:2:0")
            with server(d, env=config) as url:
                self.wait_cleanup(d)
                self.assertEqual(post(url, "/query", {})["count"], 9)
                objects = client.list_objects_v2(Bucket="metrics", Prefix=prefix)["Contents"]
                self.assertEqual({o["Key"].removeprefix(prefix) for o in objects},
                                 {"HEAD", "FLOOR", "3.seg", "3.json"})
            with tempfile.TemporaryDirectory() as fresh, server(fresh, env=config) as url:
                self.assertEqual(post(url, "/query", {})["count"], 3)

    def test_restart_after_remote_floor_commit(self):
        with s3() as (env, client), tempfile.TemporaryDirectory() as d:
            prefix = "commit-window/"
            config = dict(env, GS_S3_URL=env["GS_S3_URL"].removesuffix("run") + prefix[:-1],
                          GS_SEAL_MS="0", GS_LOCAL_SECONDS="0")
            with server(d, env=config) as url:
                for _ in range(3):
                    post(url, "/v1/metrics", gauges(1))
                wait_status(url, lambda s: s["published"] == 3)
            # An uncommitted range must never trigger deletes.
            journal = Path(d, "cleanup")
            journal.write_text("1:2:0")
            with server(d, env=config) as url:
                self.wait_cleanup(d)
                self.assertEqual(post(url, "/query", {})["count"], 9)
            # If the remote marker advanced, finish the interrupted local switch.
            journal.write_text("1:2:0")
            client.put_object(Bucket="metrics", Key=prefix+"FLOOR", Body=b"2")
            with server(d, env=config) as url:
                self.wait_cleanup(d)
                self.assertEqual(Path(d, "floor").read_text(), "2")
                self.assertEqual(post(url, "/query", {})["count"], 3)
                self.assertFalse(Path(d, "1.json").exists())

    def test_expiry_cleans_raw_object_after_s3_only_restore(self):
        with s3() as (env, client), tempfile.TemporaryDirectory() as d:
            prefix = "roll-cleanup/"
            config = dict(env, GS_S3_URL=env["GS_S3_URL"].removesuffix("run") + prefix[:-1])
            with server(d, env=dict(config, GS_S3_STEP_SECONDS="10")) as url:
                post(url, "/v1/metrics", gauges())
                wait_status(url, lambda s: s["compacted"] == 1)
                self.wait_cleanup(d)
            # The recovered manifest alone cannot prove the old DELETE succeeded.
            client.put_object(Bucket="metrics", Key=prefix+"1.seg", Body=b"leftover")
            with tempfile.TemporaryDirectory() as fresh, server(
                fresh, env=dict(config, GS_S3_SECONDS="1")
            ) as url:
                wait_status(url, lambda s: s["expired_through"] == 1)
                self.wait_cleanup(fresh)
                objects = client.list_objects_v2(Bucket="metrics", Prefix=prefix)["Contents"]
                self.assertEqual({o["Key"].removeprefix(prefix) for o in objects}, {"HEAD", "FLOOR"})
