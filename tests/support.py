import json
import logging
import os
import subprocess
import time
from contextlib import contextmanager
from urllib.request import Request, urlopen

NATIVE = os.environ.get("GS_TEST_NATIVE") == "1"
BINARY = "build/gs-native" if NATIVE else "build/gs"
FORMATS = ("native",) if NATIVE else ("native", "parquet")


def post(url, path, data, token=None):
    proto = isinstance(data, bytes)
    req = Request(
        url + path,
        data if proto else json.dumps(data).encode(),
        {"Content-Type": "application/x-protobuf" if proto else "application/json"},
    )
    if token:
        req.add_header("Authorization", "Bearer " + token)
    with urlopen(req, timeout=10) as response:
        return response.read() if proto else json.load(response)


@contextmanager
def server(directory, fmt="native", env=None):
    with server_process(directory, fmt, env) as (url, _):
        yield url


@contextmanager
def server_process(directory, fmt="native", env=None):
    if env is None:
        env = local_env()
    p = subprocess.Popen(
        [BINARY, "serve", directory, fmt, "0"],
        env=env,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        url = p.stdout.readline().strip()
        assert url.startswith("http://"), "server failed to start"
        yield url, p
    finally:
        p.kill()
        p.wait()
        p.stdout.close()


def local_env():
    return {k: v for k, v in os.environ.items() if not k.startswith(("GS_", "AWS_"))}


def wait_status(url, condition, token=None, *, logs=False, traces=False, profiles=False):
    request = Request(url + ("/status/profiles" if profiles else "/status/traces" if traces else "/status/logs" if logs else "/status"))
    if token:
        request.add_header("Authorization", "Bearer " + token)
    deadline = time.monotonic() + 20
    while True:
        with urlopen(request, timeout=5) as f:
            status = json.load(f)
        if status["failed"] or time.monotonic() > deadline:
            raise RuntimeError(status)
        if condition(status):
            return status
        time.sleep(0.005)


@contextmanager
def s3():
    import boto3
    from moto.server import ThreadedMotoServer

    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    service = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    service.start()
    try:
        host, port = service.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        # ThreadedMotoServer shares its in-memory backends across instances.
        with urlopen(Request(endpoint + "/moto-api/reset", b""), timeout=5):
            pass
        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id="test",
            aws_secret_access_key="test",
            region_name="us-east-1",
        )
        client.create_bucket(Bucket="metrics")
        yield (
            dict(
                local_env(),
                GS_S3_URL=endpoint + "/metrics/run",
                AWS_ACCESS_KEY_ID="test",
                AWS_SECRET_ACCESS_KEY="test",
            ),
            client,
        )
    finally:
        service.stop()
