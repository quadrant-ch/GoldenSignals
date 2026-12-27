"""Send a synthetic S3 workload to a local GoldenSignals process."""

import sys
from urllib.request import Request, urlopen

from benchmarks.compare import workload

endpoint = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:4318"
req = Request(
    endpoint + "/v1/metrics",
    workload(0, 1024, False),
    {"Content-Type": "application/x-protobuf"},
)
with urlopen(req, timeout=10) as response:
    print(response.status)
