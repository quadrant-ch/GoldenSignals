# Profile storage and correlation

Use OTLP ProfilesService v1development with the OpenTelemetry Proto
v1.10.0 schema. The service accepts binary Protobuf or JSON over HTTP at
`/v1development/profiles` (also `/v1/profiles`) and unary gRPC on the
configured gRPC port. The profile schema is experimental. Check the
sender's schema before upgrading. Use hexadecimal profile, span and
trace IDs in JSON.

```sh
build/gs-native profiles cpu --since 1h --where resource.service.name=storage
build/gs-native profiles --limit 0
build/gs-native profiles --stream
```

A row represents one profile. The name is its sample type, with a separate unit field, or `profile`
when unset. Time and duration are nanoseconds. An unset timestamp is zero.
Filter profile-level attributes with `--where`. The row contains `profileId`, the sample count in `samples` and the Base64
Protobuf `profile`. Use `dictionaryIndex` to select the Base64
`ProfilesDictionary` from the response's `dictionaries` array. Paged and
streamed rows include `dictionary` directly so each line can be decoded alone.

For example, decode the first row of a saved response with the Python
development dependencies installed.

```python
import base64
import json
from opentelemetry.proto.profiles.v1development.profiles_pb2 import Profile, ProfilesDictionary

with open("result.json") as f:
    result = json.load(f)
row = result["rows"][0]
profile = Profile.FromString(base64.b64decode(row["profile"]))
dictionary = ProfilesDictionary.FromString(base64.b64decode(
    result["dictionaries"][row["dictionaryIndex"]]))
print(len(profile.samples), len(dictionary.stack_table))
```

## Correlate spans and logs

```sh
build/gs-native correlate 0123456789abcdef0123456789abcdef --since 1h
build/gs-native correlate 0123456789abcdef0123456789abcdef --span-id 0102030405060708
```

Send the equivalent JSON to `POST /query`.

```json
{"signal":"correlate","trace_id":"0123456789abcdef0123456789abcdef","span_id":"0102030405060708"}
```

The result has separate `traces` and `logs` sections. The time window,
attribute filters and row limit apply to each. A span ID narrows both
sections. Use a common resource label when filtering across signals.
The CLI exits with code 2 if either section is incomplete. Both scans
share a five-second budget. Traces can use up to half. The scans run in
sequence, so newly arriving telemetry may appear in only one section.
Use the separate log and trace commands for pagination. Profiles retain
their link tables for client decoding and do not participate in this query.
