import subprocess
import tempfile
import unittest

from benchmarks.compare import ExportMetricsServiceRequest
from tests.support import BINARY, FORMATS, local_env, post, server, wait_status


def metrics(n=1024, width=2):
    req = ExportMetricsServiceRequest()
    metrics = req.resource_metrics.add().scope_metrics.add().metrics
    for t in (1, 2):
        c = metrics.add(name=f"counter{t}").sum
        c.is_monotonic = True
        h = metrics.add(name=f"latency{t}").histogram
        exp = metrics.add(name=f"exp{t}").exponential_histogram
        c.aggregation_temporality = h.aggregation_temporality = exp.aggregation_temporality = t
        for i in range(n):
            times = dict(time_unix_nano=1000+i, start_time_unix_nano=999+i if t == 1 else 999)
            c.data_points.add(**times, as_int=2 if t == 1 else 2**54+2*i)
            h.data_points.add(**times, count=4, bucket_counts=[2,2]+[0]*(width-1),explicit_bounds=range(1,width+1))
            e = exp.data_points.add(**times, count=4, zero_count=1)
            e.negative.bucket_counts.append(1)
            e.positive.bucket_counts.extend([1,1])
    return req.SerializeToString()


class Rollups(unittest.TestCase):
    def test_rate_and_histograms(self):
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as root:
                env = dict(local_env(),GS_LOCAL_STEP_SECONDS="1",GS_SEAL_MS="0")
                with server(root,fmt,env) as url:
                    post(url,"/v1/metrics",metrics())
                    wait_status(url,lambda s:s["compacted"] == 1)
                    for t in (1,2):
                        for name,op,want in [("counter","rate",2e9),("latency","p75",1.5),
                                             ("exp","p75",2),("exp","p25",-1),("exp","p50",0)]:
                            r = post(url,"/query",dict(name=name+str(t),op=op))
                            self.assertTrue(r["complete"],r)
                            self.assertEqual(r["count"],1024)
                            self.assertAlmostEqual(r["rows"][0]["value"],want)
                        exp = post(url,"/query",dict(name=f"exp{t}"))
                        self.assertEqual(len(exp["rows"]),1)
                        self.assertEqual(exp["rows"][0]["value"]["count"],"4096" if t == 1 else "4")
                        self.assertFalse(post(url,"/query",dict(name=f"counter{t}",op="rate",start=1002))["complete"])
                subprocess.run([BINARY,"verify",root],env=env,check=True,capture_output=True)

    def test_reset_and_histogram_summaries(self):
        req = ExportMetricsServiceRequest.FromString(metrics())
        ms = req.resource_metrics[0].scope_metrics[0].metrics
        for i,p in enumerate(ms[3].sum.data_points):
            p.as_int = i % 512
        for i,p in enumerate(ms[1].histogram.data_points):
            p.sum, p.min, p.max = 3, 0.25, 1.75
            p.bucket_counts[:] = [4,0,0] if i < 256 else [0,4,0]
        ms[4].histogram.data_points[-1].bucket_counts[:] = [4,0,0]
        with tempfile.TemporaryDirectory() as root, server(root,env=dict(local_env(),GS_LOCAL_STEP_SECONDS="1",GS_SEAL_MS="0")) as url:
            post(url,"/v1/metrics",req.SerializeToString())
            wait_status(url,lambda s:s["compacted"]==1)
            rate = post(url,"/query",dict(name="counter2",op="rate"))["rows"][0]
            self.assertEqual(rate["resets"],1)
            self.assertAlmostEqual(rate["value"],1022e9/1023,places=5)
            for name,want in [("latency1",4/3),("latency2",0.5)]:
                self.assertAlmostEqual(post(url,"/query",dict(name=name,op="p50"))["rows"][0]["value"],want)
            r = post(url,"/query",dict(name="latency1"))
            self.assertFalse(r["complete"])
            self.assertEqual(len(r["rows"]),1)
            row = r["rows"][0]
            self.assertEqual((row["samples"],row["last"]),(1024,2023))
            v = row["value"]
            self.assertEqual((v["sum"],v["min"],v["max"]),(3072,0.25,1.75))

    def test_exponential_scale_alignment(self):
        for t in (1,2):
            req = ExportMetricsServiceRequest()
            h = req.resource_metrics.add().scope_metrics.add().metrics.add(name="x").exponential_histogram
            h.aggregation_temporality = t
            for i,scale in enumerate([2,0]):
                p = h.data_points.add(time_unix_nano=10+i,count=2,scale=scale)
                p.attributes.add(key="series").value.int_value = i
                p.positive.offset = -1
                p.positive.bucket_counts.append(1)
                p.negative.offset = -1
                p.negative.bucket_counts.append(1)
            with tempfile.TemporaryDirectory() as root, server(root) as url:
                post(url,"/v1/metrics",req.SerializeToString())
                for op,want in [("p25",-2**-0.5),("p75",2**-0.5)]:
                    r = post(url,"/query",dict(op=op,name="x"))
                    self.assertTrue(r["complete"],r)
                    self.assertAlmostEqual(r["rows"][0]["value"],want)

    def test_nonfinite_sum(self):
        req = ExportMetricsServiceRequest.FromString(metrics())
        req.resource_metrics[0].scope_metrics[0].metrics[1].histogram.data_points[0].sum = float("inf")
        with tempfile.TemporaryDirectory() as root, server(root, env=dict(local_env(), GS_LOCAL_STEP_SECONDS="1", GS_SEAL_MS="0")) as url:
            post(url, "/v1/metrics", req.SerializeToString())
            wait_status(url, lambda s: s["compacted"] == 1)
            rows = post(url, "/query", dict(name="latency1"))["rows"]
            self.assertEqual(rows[0]["value"]["sum"], "Infinity")
            self.assertEqual(rows[1]["samples"], 1023)
