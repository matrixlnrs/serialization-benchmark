# serialization-benchmark

"""Compare JSON, Avro et Protobuf : taille, sérialisation, désérialisation.

pip install fastavro protobuf
python bench_formats.py

Les messages sont fictifs. Pour tester un autre message, adapter make_message(),
le schéma AVRO et la définition Protobuf (les trois doivent rester identiques).
"""
import gzip
import io
import json
import platform
import random
import statistics
import time
import uuid

import fastavro
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

MESSAGES = 500      # messages différents par scénario
REPEATS = 15        # passages mesurés, on garde la médiane
SCENARIOS = {"petit": 1, "moyen": 20, "grand": 200}  # nombre de mesures par message

AVRO = fastavro.parse_schema({
    "type": "record", "name": "Event", "fields": [
        {"name": "id", "type": "string"},
        {"name": "timestamp", "type": "long"},
        {"name": "source", "type": "string"},
        {"name": "sequence", "type": "int"},
        {"name": "valid", "type": "boolean"},
        {"name": "measures", "type": {"type": "array", "items": {
            "type": "record", "name": "Measure", "fields": [
                {"name": "name", "type": "string"},
                {"name": "value", "type": "double"},
                {"name": "quality", "type": "int"}]}}},
    ]})


def build_proto():
    F = descriptor_pb2.FieldDescriptorProto
    f = descriptor_pb2.FileDescriptorProto(name="event.proto", package="bench", syntax="proto3")

    def add(msg, fields):
        for number, (name, kind) in enumerate(fields, 1):
            msg.field.add(name=name, number=number, type=kind, label=F.LABEL_OPTIONAL)

    add(f.message_type.add(name="Measure"),
        [("name", F.TYPE_STRING), ("value", F.TYPE_DOUBLE), ("quality", F.TYPE_INT32)])
    event = f.message_type.add(name="Event")
    add(event, [("id", F.TYPE_STRING), ("timestamp", F.TYPE_INT64), ("source", F.TYPE_STRING),
                ("sequence", F.TYPE_INT32), ("valid", F.TYPE_BOOL)])
    event.field.add(name="measures", number=6, type=F.TYPE_MESSAGE,
                    label=F.LABEL_REPEATED, type_name=".bench.Measure")
    pool = descriptor_pool.DescriptorPool()
    pool.Add(f)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName("bench.Event"))


Event = build_proto()


def make_message(rng, n):
    return {
        "id": str(uuid.UUID(int=rng.getrandbits(128))),
        "timestamp": 1_760_000_000_000 + rng.randrange(10**9),
        "source": f"service-{rng.randrange(20)}",
        "sequence": rng.randrange(10**6),
        "valid": rng.random() > 0.1,
        "measures": [{"name": f"capteur_{i}", "value": rng.uniform(-1000, 1000),
                      "quality": rng.randrange(101)} for i in range(n)],
    }


def json_enc(m):
    return json.dumps(m, separators=(",", ":")).encode()


def avro_enc(m):
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, AVRO, m)
    return buf.getvalue()


def avro_dec(b):
    return fastavro.schemaless_reader(io.BytesIO(b), AVRO, None)


def proto_enc(m):
    return Event(**m).SerializeToString()


def proto_dec(b):
    # Conversion en dict pour comparer au même résultat final que JSON et Avro.
    e = Event.FromString(b)
    return {"id": e.id, "timestamp": e.timestamp, "source": e.source, "sequence": e.sequence,
            "valid": e.valid, "measures": [{"name": x.name, "value": x.value, "quality": x.quality}
                                            for x in e.measures]}


FORMATS = {"JSON": (json_enc, json.loads), "Avro": (avro_enc, avro_dec),
           "Protobuf": (proto_enc, proto_dec)}


def timed(func, items):
    start = time.perf_counter_ns()
    for item in items:
        func(item)
    return (time.perf_counter_ns() - start) / len(items) / 1000  # µs par message


def main():
    print(f"Python {platform.python_version()}, {MESSAGES} messages, médiane de {REPEATS} passages")
    print(f"{'scénario':9}{'format':10}{'octets':>9}{'gzip':>9}{'sérial. µs':>12}{'désérial. µs':>14}")
    for scenario, n in SCENARIOS.items():
        rng = random.Random(42)
        msgs = [make_message(rng, n) for _ in range(MESSAGES)]
        encoded = {}
        for name, (enc, dec) in FORMATS.items():
            encoded[name] = [enc(m) for m in msgs]
            assert [dec(b) for b in encoded[name]] == msgs, f"{name} : données altérées"
        times = {name: ([], []) for name in FORMATS}
        for _ in range(REPEATS):  # formats alternés à chaque passage
            for name, (enc, dec) in FORMATS.items():
                times[name][0].append(timed(enc, msgs))
                times[name][1].append(timed(dec, encoded[name]))
        for name in FORMATS:
            size = statistics.mean(map(len, encoded[name]))
            zipped = statistics.mean(len(gzip.compress(b)) for b in encoded[name])
            e, d = map(statistics.median, times[name])
            print(f"{scenario:9}{name:10}{size:9.0f}{zipped:9.0f}{e:12.1f}{d:14.1f}")


if __name__ == "__main__":
    main()
