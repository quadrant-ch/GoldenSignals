import json
import os
import subprocess
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from shutil import copyfile
from urllib.error import HTTPError

from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import (
    ExportMetricsServiceRequest,
)

from tests.support import BINARY, FORMATS, local_env, post, s3, server, wait_status


def batch():
    req = ExportMetricsServiceRequest()
    metrics = req.resource_metrics.add().scope_metrics.add().metrics
    m = metrics.add(name="requests")
    m.sum.aggregation_temporality = 2
    m.sum.is_monotonic = True
    for t, v in [(100, 42), (101, 55)]:
        m.sum.data_points.add(time_unix_nano=t, as_int=v).attributes.add(
            key="op"
        ).value.string_value = "GET"
    metrics.add(name="other").gauge.data_points.add(time_unix_nano=101, as_double=3.5)
    return req.SerializeToString()


class Pipeline(unittest.TestCase):
    def test_write_timing(self):
        """Write timing accounts for accepted commits without counting reads."""
        with tempfile.TemporaryDirectory() as d, server(d) as url:
            for _ in range(2):
                post(url, "/v1/metrics", batch())
            status = wait_status(url, lambda s: not s["pending"])
            self.assertEqual(status["commits"], 2)
            self.assertEqual(status["accepted"], 2)
            self.assertGreater(status["wal_ns"], 0)
            self.assertGreater(status["validation_ns"], 0)
            self.assertGreaterEqual(status["queue_ns"], 0)
            self.assertGreaterEqual(status["catalog_wait_ns"], 0)
            self.assertEqual(wait_status(url, lambda s: True)["wal_ns"], status["wal_ns"])

    def test_burst(self):
        """A burst stays queryable before and after sealing into fewer segments."""
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as d:
                env = dict(local_env(), GS_SEAL_MS="500")
                with server(d, fmt, env) as url:
                    for _ in range(8):
                        post(url, "/v1/metrics", batch())
                    self.assertEqual(post(url, "/query", {})["count"], 24)
                    filtered = post(url, "/query", {"name": "other", "limit": 1})
                    self.assertEqual(filtered["count"], 8)
                    self.assertEqual(filtered["rows"][0]["value"], 3.5)
                    status = wait_status(url, lambda s: not s["pending"])
                    self.assertLess(status["last"], 8)
                with server(d, fmt) as url:
                    rows = post(url, "/query", {"name": "requests"})["rows"]
                    self.assertEqual([r["value"] for r in rows], [42, 55] * 8)

    def test_concurrent_writers(self):
        """Concurrent senders see every acknowledged value once after a hard stop."""

        def send(value):
            req = ExportMetricsServiceRequest()
            metric = req.resource_metrics.add().scope_metrics.add().metrics.add(name="unique")
            metric.gauge.data_points.add(time_unix_nano=100, as_int=value)
            post(url, "/v1/metrics", req.SerializeToString())

        with tempfile.TemporaryDirectory() as d:
            with server(d, env=dict(local_env(), GS_SEAL_MS="5000")) as url:
                with ThreadPoolExecutor(8) as pool:
                    list(pool.map(send, range(64)))
                status = wait_status(url, lambda s: True)
                self.assertEqual(status["accepted"], 64)
                self.assertLessEqual(status["commits"], 64)
            with server(d) as url:
                wait_status(url, lambda s: not s["pending"])
                rows = post(url, "/query", {"name": "unique"})["rows"]
                self.assertEqual(sorted(r["value"] for r in rows), list(range(64)))

    def test_histogram_remap(self):
        """Histogram indexes and scalar bits survive merging unrelated requests."""
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as d:
                with server(d, fmt, dict(local_env(), GS_SEAL_MS="500")) as url:
                    for n in (2, 7):
                        req = ExportMetricsServiceRequest()
                        metrics = req.resource_metrics.add().scope_metrics.add().metrics
                        metrics.add(name="scalar").gauge.data_points.add(
                            time_unix_nano=n, as_int=-n
                        )
                        metrics.add(name="latency").histogram.data_points.add(
                            time_unix_nano=n, count=n, bucket_counts=[n]
                        )
                        post(url, "/v1/metrics", req.SerializeToString())
                    status = wait_status(url, lambda s: not s["pending"])
                    self.assertEqual(status["last"], 1)
                    self.assertEqual(status["replayed"], 0)
                    window = post(url, "/query", {"start": 2, "end": 7, "limit": 0})
                    self.assertTrue(window["complete"])
                    self.assertEqual(window["count"], 2)
                    rows = post(url, "/query", {})["rows"]
                    self.assertEqual([r["value"] for r in rows[::2]], [-2, -7])
                    self.assertEqual([r["value"]["count"] for r in rows[1::2]], ["2", "7"])

    def test_parsed_cache_limit(self):
        """A parsed group too large to cache replays every frame from disk."""
        req = ExportMetricsServiceRequest()
        resource = req.resource_metrics.add()
        resource.resource.attributes.add(key="context").value.string_value = "x" * 16384
        gauge = resource.scope_metrics.add().metrics.add(name="many").gauge
        for i in range(512):
            point = gauge.data_points.add(time_unix_nano=100, as_int=i)
            point.attributes.add(key="index").value.int_value = i
        with tempfile.TemporaryDirectory() as d:
            with server(d, env=dict(local_env(), GS_SEAL_MS="1000")) as url:
                post(url, "/v1/metrics", batch())
                post(url, "/v1/metrics", req.SerializeToString())
                status = wait_status(url, lambda s: not s["pending"])
                self.assertEqual(status["replayed"], 1)
                self.assertEqual(post(url, "/query", {"limit": 0})["count"], 515)
                self.assertEqual(post(url, "/query", {"name": "many", "limit": 0})["count"], 512)

    def test_torn_tail(self):
        """An incomplete append never hides a complete acknowledged frame."""
        with tempfile.TemporaryDirectory() as d:
            with server(d, env=dict(local_env(), GS_SEAL_MS="60000")) as url:
                post(url, "/v1/metrics", batch())
            wal = Path(d, "1.wal")
            original = wal.read_bytes()
            for n in (1, 20, len(original) - 1):
                with self.subTest(tail=n), tempfile.TemporaryDirectory() as fresh:
                    Path(fresh, "mode").write_text("local")
                    Path(fresh, "1.wal").write_bytes(original + original[:n])
                    with server(fresh) as url:
                        status = wait_status(url, lambda s: not s["pending"])
                        self.assertEqual(status["replayed"], 1)
                        self.assertEqual(post(url, "/query", {})["count"], 3)

    def test_legacy_wal_and_manifest(self):
        """Existing unframed WALs and manifests remain readable after an upgrade."""
        with tempfile.TemporaryDirectory() as d:
            Path(d, "mode").write_text("local")
            Path(d, "1.wal").write_bytes(batch())
            with server(d) as url:
                wait_status(url, lambda s: not s["pending"])
            manifest = Path(d, "1.json")
            meta = json.loads(manifest.read_bytes())
            meta.pop("checksum", None)
            manifest.write_text(json.dumps(meta))
            with server(d) as url:
                self.assertEqual(post(url, "/query", {"limit": 0})["count"], 3)

    def test_corrupt_segment(self):
        """Counts and row queries both flag a segment replaced with different data."""
        with tempfile.TemporaryDirectory() as d:
            with server(d, env=dict(local_env(), GS_SEAL_MS="0")) as url:
                for value in (42, 43):
                    req = ExportMetricsServiceRequest.FromString(batch())
                    req.resource_metrics[0].scope_metrics[0].metrics[0].sum.data_points[0].as_int = value
                    post(url, "/v1/metrics", req.SerializeToString())
                wait_status(url, lambda s: not s["pending"])
            Path(d, "1.seg").write_bytes(Path(d, "2.seg").read_bytes())
            with server(d) as url:
                for limit in (0, 1):
                    result = post(url, "/query", {"limit": limit})
                    self.assertFalse(result["complete"])
                    self.assertEqual(result["missing"], [1])
                    self.assertEqual(result["count"], 3)

    def test_interrupted_seal(self):
        """The committed manifest wins over a leftover WAL without duplicating rows."""
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as d:
                with server(d, fmt, dict(local_env(), GS_SEAL_MS="60000")) as url:
                    for _ in range(3):
                        post(url, "/v1/metrics", batch())
                wal = Path(d, "1.wal").read_bytes()
                with server(d, fmt) as url:
                    wait_status(url, lambda s: not s["pending"])
                for committed in (False, True):
                    with tempfile.TemporaryDirectory() as fresh:
                        for key in ("mode", "1.seg"):
                            copyfile(Path(d, key), Path(fresh, key))
                        Path(fresh, "1.wal").write_bytes(wal)
                        if committed:
                            copyfile(Path(d, "1.json"), Path(fresh, "1.json"))
                        with server(fresh, fmt) as url:
                            status = wait_status(url, lambda s: not s["pending"])
                            self.assertEqual(status["replayed"], int(not committed))
                            result = post(url, "/query", {})
                            self.assertTrue(result["complete"])
                            self.assertEqual(result["count"], 9)

    def test_damaged_frame(self):
        """A complete frame with a bad checksum fails closed and stays on disk."""
        with tempfile.TemporaryDirectory() as d:
            with server(d, env=dict(local_env(), GS_SEAL_MS="60000")) as url:
                post(url, "/v1/metrics", batch())
            path = Path(d, "1.wal")
            data = bytearray(path.read_bytes())
            data[-1] ^= 1
            path.write_bytes(data)
            with server(d) as url:
                result = post(url, "/query", {"limit": 0})
                self.assertFalse(result["complete"])
                self.assertEqual(result["missing"], [1])
            self.assertEqual(path.read_bytes(), data)

    def test_restart(self):
        """A synced batch survives a kill and respects name and time filters."""
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as d:
                with server(d, fmt) as url:
                    self.assertEqual(post(url, "/v1/metrics", batch()), b"")
                with server(d, fmt) as url:
                    result = post(url, "/query", {"name": "requests", "start": 101})
                    self.assertTrue(result["complete"])
                    self.assertEqual(result["count"], 1)
                    self.assertEqual(result["rows"][0]["value"], 55)

    def test_s3_recovery(self):
        """An empty local store reads published samples and reports missing objects."""
        with s3() as (env, client):
            for fmt in FORMATS:
                with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as d:
                    config = dict(env, GS_S3_URL=env["GS_S3_URL"] + fmt)
                    with server(d, fmt, config) as url:
                        post(url, "/v1/metrics", batch())
                        wait_status(url, lambda s: s["published"] == 1)
                    with (
                        tempfile.TemporaryDirectory() as fresh,
                        server(fresh, fmt, config) as url,
                    ):
                        result = json.loads(
                            subprocess.check_output(
                                [BINARY, "query", url, "--name", "other"]
                            )
                        )
                        self.assertEqual(result["rows"][0]["value"], 3.5)
                        args = {"op": "sum", "name": "requests", "group_by": "op"}
                        grouped = post(url, "/query", args)
                        self.assertEqual(grouped["rows"], [{"group": "GET", "value": 97}])
                        client.delete_object(Bucket="metrics", Key=f"run{fmt}/1.seg")
                        partial = post(url, "/query", args)
                        self.assertFalse(partial["complete"])
                        self.assertEqual(partial["missing"], [1])
                        self.assertEqual(partial["rows"], [])
                        proc = subprocess.run(
                            [BINARY, "query", url], check=False, capture_output=True
                        )
                        self.assertEqual(proc.returncode, 2)
                        self.assertEqual(json.loads(proc.stdout)["missing"], [1])

    def test_pressure(self):
        """A full local store refuses new data with a retryable response."""
        with (
            tempfile.TemporaryDirectory() as d,
            server(d, env=dict(local_env(), GS_MAX_BYTES="1")) as url,
        ):
            with self.assertRaises(HTTPError) as error:
                post(url, "/v1/metrics", batch())
            error.exception.close()
            self.assertEqual(error.exception.code, 503)
            self.assertEqual(error.exception.headers["Retry-After"], "1")
            self.assertEqual(post(url, "/query", {})["count"], 0)

    def test_reject_bad_batch(self):
        """Invalid protobuf receives an OTLP error without a WAL entry."""
        from google.rpc.status_pb2 import Status

        with tempfile.TemporaryDirectory() as d, server(d) as url:
            with self.assertRaises(HTTPError) as err:
                post(url, "/v1/metrics", b"\xff")
            with err.exception as response:
                self.assertEqual(response.code, 400)
                self.assertEqual(
                    response.headers["Content-Type"], "application/x-protobuf"
                )
                self.assertEqual(Status.FromString(response.read()).code, 3)
            self.assertEqual(post(url, "/query", {})["count"], 0)

    def test_local_expiry_sweep(self):
        """A sweep expires a group of old segments and retains recent rows on restart."""
        with tempfile.TemporaryDirectory() as d:
            env = dict(local_env(), GS_SEAL_MS="0", GS_LOCAL_SECONDS="60")
            with server(d, env=env) as url:
                for _ in range(5):
                    post(url, "/v1/metrics", batch())
                wait_status(url, lambda s: not s["pending"])
            for i in range(1, 5):
                os.utime(Path(d, f"{i}.seg"), (1, 1))
            with server(d, env=env) as url:
                post(url, "/v1/metrics", batch())
                wait_status(url, lambda s: not s["pending"])
                self.assertEqual(post(url, "/query", {})["count"], 6)
            for suffix in ("seg", "json"):
                self.assertEqual(
                    {f.stem for f in Path(d).glob(f"*.{suffix}")}, {"5", "6"}
                )
            with server(d, env=env) as url:
                self.assertEqual(post(url, "/query", {"limit": 0})["count"], 6)

    def test_retention_during_outage(self):
        """A failed upload keeps expired local data readable until publication."""
        with s3() as (env, client), tempfile.TemporaryDirectory() as d:
            client.delete_bucket(Bucket="metrics")
            # A missing bucket returns 404 for the initial HEAD lookup.
            with server(d, env=dict(env, GS_LOCAL_SECONDS="0")) as url:
                post(url, "/v1/metrics", batch())
                wait_status(url, lambda s: s["pending"] == 0)
                self.assertEqual(post(url, "/query", {})["count"], 3)
                self.assertTrue(Path(d, "1.seg").is_file())
                self.assertEqual(wait_status(url, lambda s: True)["published"],0)
                client.create_bucket(Bucket="metrics")
                wait_status(url, lambda s: s["published"] == 1)
                self.assertFalse(Path(d, "1.seg").exists())
                self.assertEqual(post(url, "/query", {})["count"], 3)

    def test_histogram(self):
        """Both readers preserve bucket boundaries, counts and point attributes."""
        for fmt in FORMATS:
            with (
                self.subTest(fmt=fmt),
                tempfile.TemporaryDirectory() as d,
                server(d, fmt) as url,
            ):
                req = ExportMetricsServiceRequest()
                h = (
                    req.resource_metrics.add()
                    .scope_metrics.add()
                    .metrics.add(name="latency")
                    .histogram
                )
                h.aggregation_temporality = 1
                p = h.data_points.add(
                    time_unix_nano=300,
                    count=3,
                    explicit_bounds=[0.5],
                    bucket_counts=[1, 2],
                )
                p.attributes.add(key="op").value.string_value = "GET"
                post(url, "/v1/metrics", req.SerializeToString())
                wait_status(url, lambda s: s["pending"] == 0)
                point = post(url, "/query", {})["rows"][0]
                self.assertEqual(point["value"]["bucketCounts"], ["1", "2"])
                self.assertEqual(point["value"]["explicitBounds"], [0.5])
                self.assertEqual(point["attributes"][0]["value"]["stringValue"], "GET")

    def test_unrelated_directory(self):
        """Starting with a nonempty unrelated directory never removes user files."""
        with tempfile.TemporaryDirectory() as d:
            marker = Path(d, "keep.tmp")
            marker.write_text("unrelated")
            with self.assertRaises(AssertionError), server(d):
                pass
            self.assertEqual(marker.read_text(), "unrelated")
