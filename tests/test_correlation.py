import json
import subprocess
import tempfile
import unittest
from urllib.error import HTTPError

from benchmarks.history import bucket
from tests.support import BINARY, FORMATS, local_env, post, server, wait_status
from tests.test_logs import fixture as logs
from tests.test_traces import TRACE, fixture as spans


class Correlate(unittest.TestCase):
    def test_span_scope_and_incomplete_history(self):
        records = logs()
        record = records.resource_logs[0].scope_logs[0].log_records[0]
        record.trace_id = TRACE
        record.span_id = b"a"*8
        other = records.resource_logs[0].scope_logs[0].log_records.add()
        other.CopyFrom(record)
        other.span_id = b"z"*8
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), bucket() as (store, env), tempfile.TemporaryDirectory() as root:
                env.update(GS_LOCAL_SECONDS="0",GS_SEAL_MS="0")
                with server(root,fmt,env) as url:
                    for signal,msg in [("traces",spans()),("logs",records)]:
                        post(url,"/v1/"+signal,msg.SerializeToString())
                        wait_status(url,lambda s:s["published"]==1,logs=signal=="logs",traces=signal=="traces")
                    args = [BINARY,"correlate",TRACE.hex(),"--span-id",record.span_id.hex(),"--url",url]
                    r = json.loads(subprocess.check_output(args,env=env))
                    self.assertTrue(r["complete"])
                    for signal in ("logs","traces"):
                        self.assertEqual(r[signal]["count"],1)
                        self.assertEqual(len(r[signal]["rows"]),1)
                        self.assertEqual(r[signal]["rows"][0]["traceId"], TRACE.hex())
                        self.assertEqual(r[signal]["rows"][0]["spanId"],record.span_id.hex())
                    q = dict(signal="correlate",trace_id=TRACE.hex(),limit=0)
                    self.assertEqual(post(url,"/query",q)["logs"]["count"],2)
                    for part in ("logs","traces"):
                        self.assertEqual(post(url,"/query",q|{"span_id":"dd"*8})[part]["count"],0)
                    self.assertEqual(post(url,"/query",q)["traces"]["count"],2)
                    for extra in ({"span_id":"ff"},{"page":True},{"trace_id":""}):
                        with self.assertRaises(HTTPError) as err:
                            post(url,"/query",q|extra)
                        self.assertEqual(err.exception.code,400)
                        err.exception.close()
                    del store.objects["/bucket/run/logs/1.seg"]
                    r = post(url,"/query",q)
                    self.assertFalse(r["complete"])
                    self.assertTrue(r["traces"]["complete"])
                    self.assertEqual(r["logs"]["missing"],[1])

    def test_local_span_filter(self):
        for delay in ("60000", "0"):
            with tempfile.TemporaryDirectory() as root, server(root, env=dict(local_env(), GS_SEAL_MS=delay)) as url:
                for signal, msg in [("traces", spans()), ("logs", logs())]:
                    post(url, "/v1/" + signal, msg.SerializeToString())
                    if delay == "0":
                        wait_status(url, lambda s: not s["pending"], logs=signal=="logs", traces=signal=="traces")
                    span = (b"b"*8).hex()
                    result = post(url, "/query", dict(signal=signal, span_id=span))
                    self.assertTrue(result["complete"])
                    self.assertEqual(result["count"], 1)
                    self.assertEqual(result["rows"][0]["spanId"], span)
                for signal in ("metrics", "profiles"):
                    with self.assertRaises(HTTPError) as err:
                        post(url, "/query", dict(signal=signal, span_id=span))
                    self.assertEqual(err.exception.code, 400)
                    err.exception.close()
