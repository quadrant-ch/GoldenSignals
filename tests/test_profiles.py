import base64
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from urllib.error import HTTPError

import grpc
from google.protobuf.json_format import MessageToDict
from opentelemetry.proto.collector.profiles.v1development.profiles_service_pb2 import ExportProfilesServiceRequest
from opentelemetry.proto.profiles.v1development.profiles_pb2 import Profile, ProfilesDictionary

from benchmarks.history import bucket
from tests.support import BINARY, FORMATS, post, server, server_process, wait_status, local_env
from tests.test_operations import free_port


def profiles(n=1):
    req = ExportProfilesServiceRequest()
    d = req.dictionary
    d.string_table.extend(["", "cpu", "ns", "read"])
    d.function_table.add()
    d.function_table.add(name_strindex=3)
    d.location_table.add()
    d.location_table.add().lines.add(function_index=1)
    d.stack_table.add()
    d.stack_table.add(location_indices=[1])
    rp = req.resource_profiles.add()
    rp.resource.attributes.add(key="service.name").value.string_value = "storage"
    scope = rp.scope_profiles.add()
    for i in range(n):
        p = scope.profiles.add(time_unix_nano=100+i, duration_nano=20, profile_id=(i+1).to_bytes(16))
        p.sample_type.type_strindex = 1
        p.sample_type.unit_strindex = 2
        p.samples.add(stack_index=1, values=[19])
    return req


class Profiles(unittest.TestCase):
    def test_transports_and_restore(self):
        req = profiles(2)
        body = req.SerializeToString()
        as_json = MessageToDict(req)
        for p in as_json["resourceProfiles"][0]["scopeProfiles"][0]["profiles"]:
            p["profileId"] = base64.b64decode(p["profileId"]).hex()
        for fmt in FORMATS:
            with self.subTest(fmt=fmt), bucket() as (_, env), tempfile.TemporaryDirectory() as root:
                port = free_port()
                env.update(GS_GRPC_PORT=str(port), GS_SEAL_MS="0")
                with server(root, fmt, env) as url:
                    post(url, "/v1development/profiles", body)
                    post(url, "/v1/profiles", as_json)
                    with grpc.insecure_channel(f"127.0.0.1:{port}") as ch:
                        ch.unary_unary("/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export")(body, timeout=5, wait_for_ready=True)
                    wait_status(url, lambda s:s["published"] == 3, profiles=True)
                with tempfile.TemporaryDirectory() as fresh, server(fresh,fmt,env) as url:
                    data = post(url, "/query", {"signal":"profiles", "name":"cpu", "start":101})
                    self.assertTrue(data["complete"],data)
                    self.assertEqual(data["count"],3)
                    self.assertEqual(len(data["rows"]), 3)
                    for row in data["rows"]:
                        self.assertEqual((row["time"], row["duration_ns"], row["samples"]), (101,20,1))
                        self.assertEqual(row["profileId"], (2).to_bytes(16).hex())
                        self.assertEqual(Profile.FromString(base64.b64decode(row["profile"])), req.resource_profiles[0].scope_profiles[0].profiles[1])
                        self.assertEqual(ProfilesDictionary.FromString(base64.b64decode(data["dictionaries"][row["dictionaryIndex"]])),req.dictionary)
                    out = subprocess.check_output([BINARY,"profiles","cpu","--url",url,"--limit","0"],env=env)
                    self.assertEqual(json.loads(out)["count"],6)
                subprocess.run([BINARY,"verify",root],env=env,check=True,capture_output=True)

    def test_validation_and_shutdown(self):
        with tempfile.TemporaryDirectory() as root:
            with server_process(root,env=dict(local_env(),GS_SEAL_MS="60000")) as (url,proc):
                for field in ("profile_id","time_unix_nano","stack_index","link_index","type_strindex"):
                    req = profiles()
                    p = req.resource_profiles[0].scope_profiles[0].profiles[0]
                    if field == "profile_id":
                        p.profile_id = b"bad"
                    elif field == "time_unix_nano":
                        p.time_unix_nano = 2**64-1
                    elif field == "type_strindex":
                        p.sample_type.type_strindex = -1
                    else:
                        setattr(p.samples[0],field,42)
                    with self.assertRaises(HTTPError) as error:
                        post(url, "/v1/profiles", req.SerializeToString())
                    self.assertEqual(error.exception.code,400)
                    error.exception.close()
                post(url, "/v1/profiles", profiles().SerializeToString())
                proc.terminate()
                self.assertEqual(proc.wait(8),0)
            self.assertTrue(Path(root,"profiles/1.seg").is_file())

    def test_dictionaries_survive_replay_and_streaming(self):
        with tempfile.TemporaryDirectory() as root:
            with server(root,env=dict(local_env(),GS_SEAL_MS="60000")) as url:
                for label in ("read","write"):
                    req = profiles(5)
                    req.dictionary.string_table[3] = label
                    req.dictionary.string_table.extend(["service.name","storage"])
                    req.dictionary.attribute_table.add()
                    req.dictionary.string_table.append("operation")
                    req.dictionary.attribute_table.add(key_strindex=6).value.string_value_strindex = 3
                    for profile in req.resource_profiles[0].scope_profiles[0].profiles:
                        profile.attribute_indices.append(1)
                    a = req.resource_profiles[0].resource.attributes[0]
                    a.Clear()
                    a.key_strindex = 4
                    a.value.string_value_strindex = 5
                    post(url,"/v1/profiles",req.SerializeToString())
            with server(root) as url:
                wait_status(url,lambda s:not s["pending"],profiles=True)
                q = dict(signal="profiles",where={"resource.service.name":"storage"})
                r = post(url,"/query",q)
                self.assertEqual(r["count"],10)
                self.assertEqual(post(url,"/query",q|{"where":{"operation":"write"}})["count"],5)
                self.assertEqual(r["rows"][0]["unit"],"ns")
                self.assertEqual(len(r["dictionaries"]),2)
                names = [ProfilesDictionary.FromString(base64.b64decode(r["dictionaries"][row["dictionaryIndex"]])).string_table[3] for row in r["rows"]]
                self.assertEqual(names,["read"]*5+["write"]*5)
                page = post(url,"/query",q|{"page":True,"limit":1})
                self.assertEqual(page["rows"][0]["dictionary"],r["dictionaries"][0])

    def test_dictionary_response_limit(self):
        req = profiles()
        req.dictionary.string_table.append("x"*102400)
        body = req.SerializeToString()
        with tempfile.TemporaryDirectory() as root, server(root) as url:
            for _ in range(66):
                post(url, "/v1development/profiles", body)
            r = post(url, "/query", dict(signal="profiles", limit=100))
            self.assertTrue(r["complete"])
            self.assertTrue(r["truncated"])
            self.assertEqual(r["count"], 66)
            self.assertTrue(0 < len(r["rows"]) < 66)
            self.assertEqual(len(r["rows"]), len(r["dictionaries"]))
            self.assertEqual(r["rows"][-1]["dictionaryIndex"], len(r["rows"])-1)
