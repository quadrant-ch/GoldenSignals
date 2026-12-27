"""Check all four signals against an empty release container."""
import sys

import grpc

from benchmarks.compare import workload
from tests.support import post
from tests.test_logs import EXPORT as LOGS, fixture as logs
from tests.test_operations import EXPORT as METRICS
from tests.test_profiles import profiles
from tests.test_traces import EXPORT as TRACES, fixture as traces


def main(url, rpc):
    fixtures = [
        ("metrics", METRICS, workload(0, 64, False), 64),
        ("logs", LOGS, logs().SerializeToString(), 4),
        ("traces", TRACES, traces().SerializeToString(), 3),
        ("profiles", "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export",
         profiles().SerializeToString(), 1),
    ]
    with grpc.insecure_channel(rpc) as channel:
        for signal, method, body, count in fixtures:
            path = "/v1development/profiles" if signal == "profiles" else "/v1/" + signal
            post(url, path, body)
            channel.unary_unary(method)(body, timeout=5, wait_for_ready=True)
            result = post(url, "/query", {"signal": signal, "limit": 0})
            if not result["complete"] or result["count"] != 2 * count:
                raise RuntimeError((signal, result))
            print(signal, result["count"])


if __name__ == "__main__":
    main(*sys.argv[1:])
