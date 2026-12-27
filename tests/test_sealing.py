"""Recovery and publication boundaries for concurrent segment preparation."""

import json
import tempfile
import unittest
from pathlib import Path
from time import monotonic, sleep
from urllib.request import urlopen

from benchmarks.logs import workload
from tests.support import FORMATS, local_env, post, s3, server, wait_status
from tests.test_pipeline import batch


class Sealing(unittest.TestCase):
    def test_failed_pair(self):
        for broken in (1, 2):
            with self.subTest(broken=broken), tempfile.TemporaryDirectory() as root:
                with server(root, env=dict(local_env(), GS_SEAL_MS="60000")) as url:
                    post(url, "/v1/metrics", batch())
                wal = Path(root, "1.wal").read_bytes()
                Path(root, "2.wal").write_bytes(wal * 2)
                Path(root, "3.wal").write_bytes(wal * 3)
                bad = Path(root, f"{broken}.wal")
                corrupt = bytearray(bad.read_bytes())
                corrupt[-1] ^= 1
                bad.write_bytes(corrupt)
                with server(root) as url:
                    deadline = monotonic() + 5
                    while True:
                        with urlopen(url + "/status", timeout=5) as response:
                            state = json.load(response)
                        if state["failed"]:
                            break
                        self.assertLess(monotonic(), deadline)
                        sleep(0.005)
                    self.assertEqual(state["pending"], 4 - broken)
                self.assertEqual(bad.read_bytes(), corrupt)
                for i in range(broken, 4):
                    self.assertTrue(Path(root, f"{i}.wal").exists())
                    self.assertFalse(Path(root, f"{i}.json").exists())
                # A prepared file without a manifest must never supersede the WAL.
                Path(root, f"{broken}.seg").write_bytes(b"interrupted")
                bad.write_bytes(wal * broken)
                with server(root) as url:
                    status = wait_status(url, lambda s: not s["pending"])
                    self.assertEqual(status["pending_bytes"], 0)
                    self.assertEqual(post(url, "/query", {"limit": 0})["count"], 18)
                self.assertFalse(list(Path(root).glob("*.wal")))

    def test_paired_publication(self):
        with s3() as (env, _):
            for fmt in FORMATS:
                config = dict(env, GS_S3_URL=env["GS_S3_URL"] + fmt, GS_SEAL_MS="60000")
                with self.subTest(fmt=fmt), tempfile.TemporaryDirectory() as root:
                    with server(root, fmt, config) as url:
                        post(url, "/v1/metrics", batch())
                        post(url, "/v1/logs", workload(1, 128, unique=True)[0])
                    for store in (Path(root), Path(root, "logs")):
                        wal = (store / "1.wal").read_bytes()
                        for i in range(2, 6):
                            (store / f"{i}.wal").write_bytes(wal * i)
                    with server(root, fmt, config) as url:
                        for logs in (False, True):
                            status = wait_status(url, lambda s: s["published"] == 5, logs=logs)
                            self.assertEqual(status["replayed"], 5)
                            self.assertEqual(status["pending_bytes"], 0)
                            store = Path(root, "logs") if logs else Path(root)
                            for i in range(1, 6):
                                manifest = json.loads((store / f"{i}.json").read_bytes())
                                self.assertEqual(manifest["count"], i * (128 if logs else 3))
                    with tempfile.TemporaryDirectory() as fresh, server(fresh, fmt, config) as url:
                        for signal, where, expected in [
                            ("metrics", {"op": "GET"}, 30),
                            ("logs", {"request.id": "req-0"}, 15),
                        ]:
                            result = post(url, "/query", dict(signal=signal, where=where, limit=0))
                            self.assertTrue(result["complete"])
                            self.assertEqual(result["count"], expected)
