import json
import subprocess
import tempfile
import unittest
from urllib.error import HTTPError

from benchmarks.compare import ExportMetricsServiceRequest, workload
from tests.support import BINARY, FORMATS, local_env, post, server, wait_status

SECOND = 10**9


def query(url, **args):
    return post(url, "/query", args)


class Queries(unittest.TestCase):
    def test_aggregate(self):
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as d, server(d, fmt) as url:
                post(url, "/v1/metrics", workload(0, 256, False))
                for sealed in (False, True):
                    if sealed:
                        wait_status(url, lambda s: not s["pending"])
                    args = dict(name="storage.bytes", where={"operation": "GET", "resource.service.name": "storage"})
                    raw = query(url, **args)["rows"]
                    values = [p["value"] for p in raw]
                    for op, expected in [("sum", sum(values)), ("avg", sum(values)/len(values)),
                                         ("min", min(values)), ("max", max(values))]:
                        result = query(url, op=op, **args)
                        self.assertTrue(result["complete"])
                        self.assertEqual(result["rows"], [{"value": expected}])
                    result = query(url, op="sum", group_by="operation", step=20*SECOND, **args)
                    self.assertEqual([r["group"] for r in result["rows"]], ["GET", "GET"])
                    self.assertEqual(sum(r["value"] for r in result["rows"]), sum(values))
                    self.assertAlmostEqual(query(url, op="p99", name="storage.duration")["rows"][0]["value"], .097)
                    self.assertEqual({r["name"] for r in query(url, op="metrics")["rows"]},
                                     {"storage.bytes", "storage.requests", "storage.duration"})
                    keys = query(url, op="attributes", name="storage.duration", where={"operation": "LIST"})["rows"]
                    self.assertEqual({r["key"] for r in keys}, {"resource.service.name", "operation", "bucket"})

    def test_rates(self):
        with tempfile.TemporaryDirectory() as d, server(d, env=dict(local_env(), GS_SEAL_MS="0")) as url:
            for t, a, b in [(1, 10, 20), (3, 16, 24), (5, 2, 28)]:
                req = ExportMetricsServiceRequest()
                counter = req.resource_metrics.add().scope_metrics.add().metrics.add(name="requests").sum
                counter.is_monotonic = True
                counter.aggregation_temporality = 2
                for name, n in [("a", a), ("b", b)]:
                    p = counter.data_points.add(time_unix_nano=t*SECOND, as_int=n)
                    p.attributes.add(key="bucket").value.string_value = name
                post(url, "/v1/metrics", req.SerializeToString())
                wait_status(url, lambda s: not s["pending"])
            self.assertEqual(query(url, name="requests", op="rate")["rows"], [{"value": 4, "resets": 1}])

    def test_cli(self):
        with tempfile.TemporaryDirectory() as d, server(d) as url:
            post(url, "/v1/metrics", workload(0, 64, False))
            def cli(*args):
                return subprocess.check_output([BINARY, "metrics", "storage.bytes", "--url", url, *args])
            args = dict(name="storage.bytes", op="sum", group_by="bucket", where={"operation":"GET"})
            self.assertEqual(json.loads(cli("--sum", "--group-by", "bucket", "--where", "operation=GET")), query(url, **args))
            lines = list(map(json.loads, cli("--stream", "--limit", "3").splitlines()))
            self.assertEqual(lines[:-1], query(url, name="storage.bytes")["rows"])
            self.assertTrue(lines[-1]["complete"])
            self.assertEqual(lines[-1]["count"], len(lines)-1)
            for bad in ({"op":"sum"}, {"op":"anything"}, {"start":2,"end":1}, {"page":True,"limit":0}):
                with self.assertRaises(HTTPError) as exc:
                    query(url, **bad)
                self.assertEqual(exc.exception.code, 400)
                exc.exception.close()

    def test_page_snapshot(self):
        env = dict(local_env(), GS_SEAL_MS="500")
        with tempfile.TemporaryDirectory() as d, server(d, env=env) as url:
            post(url, "/v1/metrics", workload(0, 64, False))
            raw = query(url)["rows"]
            first = query(url, page=True, limit=11)
            post(url, "/v1/metrics", workload(1, 64, False))
            wait_status(url, lambda s: not s["pending"])
            rest = query(url, page=True, cursor=first["next"])
            self.assertFalse(rest["truncated"])
            self.assertEqual(first["rows"] + rest["rows"], raw)

    def test_counter_windows_and_precision(self):
        with tempfile.TemporaryDirectory() as d, server(d) as url:
            req = ExportMetricsServiceRequest()
            metrics = req.resource_metrics.add().scope_metrics.add().metrics
            for name, temporality in [("delta", 1), ("cumulative", 2)]:
                counter = metrics.add(name=name).sum
                counter.is_monotonic = True
                counter.aggregation_temporality = temporality
                for t in (2, 3, 4):
                    counter.data_points.add(time_unix_nano=t*SECOND,
                                            start_time_unix_nano=(t-1)*SECOND if temporality == 1 else SECOND,
                                            as_int=7 if temporality == 1 else 2**60+t)
            post(url, "/v1/metrics", req.SerializeToString())
            self.assertEqual(query(url, name="delta", op="rate")["rows"][0]["value"], 7)
            rows = query(url, name="cumulative", op="rate", step=SECOND)["rows"]
            self.assertEqual([r["value"] for r in rows], [None, 1, 1])

    def test_cumulative_histogram_and_incompatible_bounds(self):
        with tempfile.TemporaryDirectory() as d, server(d) as url:
            req = ExportMetricsServiceRequest()
            hist = req.resource_metrics.add().scope_metrics.add().metrics.add(name="latency").histogram
            hist.aggregation_temporality = 2
            for t, counts in [(1, [10, 0, 0]), (2, [10, 10, 0])]:
                hist.data_points.add(time_unix_nano=t, count=sum(counts),
                                     explicit_bounds=[1, 2], bucket_counts=counts)
            post(url, "/v1/metrics", req.SerializeToString())
            self.assertEqual(query(url, name="latency", op="p50")["rows"], [{"value": 1}])
            del hist.data_points[:]
            hist.data_points.add(time_unix_nano=3, count=1, explicit_bounds=[2], bucket_counts=[1, 0])
            post(url, "/v1/metrics", req.SerializeToString())
            # Only the newest cumulative snapshot of a series contributes.
            self.assertEqual(query(url, name="latency", op="p50")["rows"], [{"value": 1}])
            del hist.data_points[:]
            other = hist.data_points.add(time_unix_nano=4, count=1, explicit_bounds=[1], bucket_counts=[1, 0])
            other.attributes.add(key="shard").value.string_value = "other"
            post(url, "/v1/metrics", req.SerializeToString())
            for op in ("p50", "rate", "sum"):
                result = query(url, name="latency", op=op)
                self.assertFalse(result["complete"])
                self.assertEqual(result["rows"], [])
                self.assertIn("error", result)

    def test_expensive_grouping_is_bounded(self):
        with tempfile.TemporaryDirectory() as d, server(d) as url:
            req = ExportMetricsServiceRequest()
            resource = req.resource_metrics.add()
            resource.resource.attributes.add(key="region").value.string_value = "x"*16384
            gauge = resource.scope_metrics.add().metrics.add(name="g").gauge
            for t in range(1, 550):
                gauge.data_points.add(time_unix_nano=t, as_int=t)
            post(url, "/v1/metrics", req.SerializeToString())
            result = query(url, name="g", op="sum", step=1, group_by="resource.region")
            self.assertFalse(result["complete"])
            self.assertIn("limit", result["error"])
            self.assertEqual(query(url, name="g", op="sum")["rows"], [{"value": sum(range(550))}])

    def test_many_series_across_segments(self):
        """A repeated series retains its identity even across split dictionaries."""
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as d, server(d, fmt) as url:
                req = ExportMetricsServiceRequest.FromString(workload(0, 2048, True))
                post(url, "/v1/metrics", req.SerializeToString())
                wait_status(url, lambda s: not s["pending"])
                points = req.resource_metrics[0].scope_metrics[0].metrics[0].sum.data_points
                for point in points:
                    point.time_unix_nano += 100 * SECOND
                    point.as_int += 100
                post(url, "/v1/metrics", req.SerializeToString())
                wait_status(url, lambda s: not s["pending"])
                args = dict(name="storage.requests")
                self.assertEqual(query(url, **args, limit=0)["count"], 2 * len(points))
                rates = query(url, **args, op="rate", group_by="operation")
                self.assertTrue(rates["complete"])
                self.assertEqual(sum(r["value"] for r in rates["rows"]), len(points))
                self.assertEqual(len(query(url, op="metrics")["rows"]), 3)
                self.assertEqual(query(url, **args, where={"bucket": "bucket-1"})["count"], 2)
                self.assertEqual(query(url, name="storage.duration", op="p99")["count"], 256)

    def test_same_attributes_different_resources(self):
        with tempfile.TemporaryDirectory() as d, server(d) as url:
            req = ExportMetricsServiceRequest()
            for service, inc in [("west", 3), ("east", 7)]:
                rm = req.resource_metrics.add()
                rm.resource.attributes.add(key="service.name").value.string_value = service
                counter = rm.scope_metrics.add().metrics.add(name="requests").sum
                counter.is_monotonic = True
                counter.aggregation_temporality = 2
                for t in (1, 2):
                    counter.data_points.add(time_unix_nano=t*SECOND, as_int=inc*t)
            post(url, "/v1/metrics", req.SerializeToString())
            wait_status(url, lambda s: not s["pending"])
            result = query(url, name="requests", op="rate", group_by="resource.service.name")
            self.assertTrue(result["complete"])
            self.assertEqual({r["group"]: r["value"] for r in result["rows"]}, {"west": 3, "east": 7})
