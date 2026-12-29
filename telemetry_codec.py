import io
import json
import os

from fastavro import (
    parse_schema,
    schemaless_reader,
    schemaless_writer,
)


VALID_SERIALIZATION = ("json", "avro")

SERIALIZATION = os.getenv(
    "SERIALIZATION", "json"
).strip().lower()


if SERIALIZATION not in VALID_SERIALIZATION:
    raise ValueError(
        f"Unsupported serialization: {SERIALIZATION}"
    )


# Schema Avro comuna tuturor componentelor
SCHEMA = parse_schema({
    "type": "record",
    "name": "Telemetry",
    "namespace": "smartcity",
    "fields": [
        {"name": "device_id", "type": "string"},
        {"name": "domain", "type": "string"},
        {"name": "zone_id", "type": "string"},
        {"name": "seq", "type": "long"},
        {"name": "ts_device", "type": "double"},
        {
            "name": "ts_bridge",
            "type": ["null", "double"],
            "default": None
        },
        {"name": "value", "type": "double"}
    ]
})


def get_serialization_mode(mode=None):
    selected = (
        os.getenv("SERIALIZATION", SERIALIZATION)
        if mode is None
        else mode
    ).strip().lower()

    if selected not in VALID_SERIALIZATION:
        raise ValueError(
            f"Unsupported serialization: {selected}"
        )

    return selected


# Serializarea mesajului
def encode(data, mode=None):
    selected = get_serialization_mode(mode)

    record = dict(data)
    record.setdefault("ts_bridge", None)

    if selected == "json":
        return json.dumps(record).encode("utf-8")

    if selected == "avro":
        buffer = io.BytesIO()
        schemaless_writer(
            buffer,
            SCHEMA,
            record
        )
        return buffer.getvalue()

    raise ValueError(
        f"Unsupported serialization: {selected}"
    )


# Deserializarea mesajului
def decode(payload, mode=None):
    selected = get_serialization_mode(mode)

    if selected == "json":
        return json.loads(
            payload.decode("utf-8")
        )

    if selected == "avro":
        return schemaless_reader(
            io.BytesIO(payload),
            SCHEMA
        )

    raise ValueError(
        f"Unsupported serialization: {selected}"
    )


# Test de validare
if __name__ == "__main__":
    for bridge_ts in (None, 1797868590.123):
        sample = {
            "device_id": "dev_0001",
            "domain": "traffic",
            "zone_id": "zone_1",
            "seq": 42,
            "ts_device": 1797868590.1,
            "ts_bridge": bridge_ts,
            "value": 42.25
        }

        for mode in ("json", "avro"):
            encoded = encode(sample, mode)
            decoded = decode(encoded, mode)

            assert decoded == sample

            print(
                f"{mode}: {len(encoded)} bytes; "
                f"round-trip PASS; "
                f"ts_bridge={bridge_ts}"
            )