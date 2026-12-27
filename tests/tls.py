"""Exercise the optional Caddy edge against a real native server."""
import json
import ssl
import subprocess
import tempfile
from pathlib import Path
from urllib.request import Request, urlopen

import grpc

from benchmarks.compare import workload
from tests.test_profiles import profiles
from tests.test_traces import EXPORT as TRACE_EXPORT, fixture as trace_fixture
from tests.test_logs import EXPORT as LOG_EXPORT, fixture as log_fixture
from tests.support import BINARY, local_env, server_process
from tests.test_operations import EXPORT, free_port


def main(root):
    cert, key = root / "cert.pem", root / "key.pem"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
        "-keyout", key, "-out", cert,
    ], check=True, capture_output=True)
    env = dict(local_env(), GS_TLS_CERT=str(cert), GS_TLS_KEY=str(key),
               XDG_CONFIG_HOME=str(root), XDG_DATA_HOME=str(root),
               GS_GRPC_PORT=free_port(), SSL_CERT_FILE=str(cert))
    for role in ("INGEST", "QUERY"):
        path = root / role
        path.write_text(role[0]*32)
        env[f"GS_{role}_TOKEN_FILE"] = str(path)
    with server_process(root / "store", env=env) as (url, _):
        port = free_port()
        env.update(GS_HTTP_PORT=url.rsplit(":", 1)[1], GS_TLS_PORT=port)
        proxy = subprocess.Popen(["caddy", "run", "--config", "deploy/Caddyfile"], env=env)
        try:
            target = "localhost:" + port
            credentials = grpc.ssl_channel_credentials(cert.read_bytes())
            with grpc.secure_channel(target, credentials) as channel:
                grpc.channel_ready_future(channel).result(timeout=8)
                payload = workload(0, 64, False)
                bearer = "Bearer " + "I"*32
                channel.unary_unary(EXPORT)(payload, metadata=(("authorization", bearer),), timeout=5)
                channel.unary_unary(LOG_EXPORT)(log_fixture().SerializeToString(),
                                                metadata=(("authorization", bearer),), timeout=5)
                channel.unary_unary(TRACE_EXPORT)(trace_fixture().SerializeToString(),
                                                  metadata=(("authorization", bearer),), timeout=5)
                channel.unary_unary("/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export")(
                    profiles().SerializeToString(), metadata=(("authorization", bearer),), timeout=5)
                request = Request("https://" + target + "/v1/metrics", payload,
                                  {"Authorization": bearer, "Content-Type": "application/x-protobuf"})
                with urlopen(request, context=ssl.create_default_context(cafile=cert), timeout=5) as response:
                    assert response.status == 200
                for args, expected in [(["traces","--url"],3), (["logs","--url"],4), (["profiles","--url"],1), (["query"],128)]:
                    reply = json.loads(subprocess.check_output([BINARY,*args,"https://" + target,"--limit","0"], env=env,timeout=10))
                    assert reply["complete"] and reply["count"] == expected, reply
        finally:
            proxy.terminate()
            proxy.wait(10)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        main(Path(directory))
