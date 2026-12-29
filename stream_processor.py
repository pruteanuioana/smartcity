
import os
import time

from collections import defaultdict
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException

from influxdb_client import (
    InfluxDBClient,
    Point,
    WritePrecision
)

from influxdb_client.client.write_api import SYNCHRONOUS

from measurement.msglog import MsgLog
from telemetry_codec import decode, SERIALIZATION
from delivery_config import SEMANTICS


LOG = MsgLog("processor")

log_row = LOG.write_kafka


# Kafka - cei 3 brokeri
BOOTSTRAP_SERVERS = [
    "kafka:29092",
    "kafka2:29092",
    "kafka3:29092"
]


# Topicuri Kafka
TOPICS = [
    "telemetry-zone_1",
    "telemetry-zone_2",
    "telemetry-zone_3"
]


# Configurare InfluxDB
INFLUX_URL = os.getenv(
    "INFLUX_URL",
    "http://influxdb:8086"
)

INFLUX_TOKEN = os.environ["INFLUX_TOKEN"]

INFLUX_ORG = os.getenv(
    "INFLUX_ORG",
    "smartcity"
)

INFLUX_BUCKET = os.getenv(
    "INFLUX_BUCKET",
    "telemetry"
)


# Configurarea ferestrelor
WINDOW_SIZE = 60

LATENESS = float(
    os.getenv("LATENESS_S", "5")
)


# Configurarea procesarii in batch-uri
BATCH_SIZE = 500

BATCH_TIMEOUT = 0.20

SLOW_WRITE_THRESHOLD_MS = 100


# Initializare client InfluxDB
influx_client = InfluxDBClient(
    url=INFLUX_URL,
    token=INFLUX_TOKEN,
    org=INFLUX_ORG
)


write_api = influx_client.write_api(
    write_options=SYNCHRONOUS
)


# Configurare Confluent Kafka Consumer
consumer_config = {
    "bootstrap.servers": ",".join(BOOTSTRAP_SERVERS),
    "group.id": "smartcity-processor",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True,
    "enable.auto.offset.store": False,
    "isolation.level": (
        "read_committed"
        if SEMANTICS == "exactly-once"
        else "read_uncommitted"
    )
}


# Initializare consumer
consumer = Consumer(consumer_config)

# Abonare la cele 3 topicuri
consumer.subscribe(TOPICS)


# Structura pentru agregarea datelor
windows = defaultdict(
    lambda: {
        "count": 0,
        "sum": 0.0
    }
)


max_ts = 0.0

late_count = 0


print(
    "Stream Processor started!",
    flush=True
)

print(
    "Kafka client: confluent-kafka",
    flush=True
)

print(
    f"Kafka serialization: {SERIALIZATION}",
    flush=True
)

print(
    f"Delivery semantics: {SEMANTICS}",
    flush=True
)

print(
    f"Batch size: {BATCH_SIZE}",
    flush=True
)

print(
    f"Batch timeout: {BATCH_TIMEOUT} s",
    flush=True
)


try:

    while True:

        # Preluarea unui batch de mesaje
        batch = consumer.consume(
            num_messages=BATCH_SIZE,
            timeout=BATCH_TIMEOUT
        )

        if not batch:
            continue

        ts_consumed = time.time()

        points = []

        rows = []

        # Procesarea mesajelor din batch
        for message in batch:

            # Verificarea erorilor Kafka
            if message.error():

                raise KafkaException(
                    message.error()
                )

            # Decodificare JSON sau Avro
            data = decode(message.value())

            zone = data.get("zone_id")

            domain = data.get("domain")

            device_id = data.get("device_id")

            value = data.get("value")

            timestamp = data.get("ts_device")

            # Validarea mesajului
            if (
                not zone
                or not domain
                or timestamp is None
                or not isinstance(value, (int, float))
            ):

                rows.append(
                    (message, data, False)
                )

                continue

            # 1. Mesaj individual - raw telemetry
            points.append(
                Point("raw_telemetry")
                .tag("zone", zone)
                .tag("domain", domain)
                .tag("device_id", str(device_id))
                .field("value", float(value))
                .field(
                    "seq",
                    int(data.get("seq", 0))
                )
                .time(
                    datetime.fromtimestamp(
                        timestamp,
                        tz=timezone.utc
                    ),
                    WritePrecision.NS
                )
            )

            rows.append(
                (message, data, True)
            )

            # 2. Agregare pe ferestre de 60 s
            window_start = (
                int(timestamp // WINDOW_SIZE)
                * WINDOW_SIZE
            )

            watermark = max_ts - LATENESS

            # Verificarea mesajelor intarziate
            if (
                window_start + WINDOW_SIZE
                <= watermark
            ):

                late_count += 1

            else:

                w = windows[
                    (zone, domain, window_start)
                ]

                w["count"] += 1

                w["sum"] += float(value)

            max_ts = max(
                max_ts,
                timestamp
            )

        # 3. Inchiderea ferestrelor trecute de watermark
        watermark = max_ts - LATENESS

        closed_windows = [
            k for k in windows
            if k[2] + WINDOW_SIZE <= watermark
        ]

        for key in closed_windows:

            stats = windows.pop(key)

            points.append(
                Point("aggregated_telemetry")
                .tag("zone", key[0])
                .tag("domain", key[1])
                .field(
                    "count",
                    stats["count"]
                )
                .field(
                    "average",
                    stats["sum"] / stats["count"]
                )
                .time(
                    datetime.fromtimestamp(
                        key[2] + WINDOW_SIZE,
                        tz=timezone.utc
                    ),
                    WritePrecision.NS
                )
            )

            print(
                f"[INFLUX AGG] zone={key[0]} "
                f"domain={key[1]} "
                f"count={stats['count']} "
                f"average={stats['sum'] / stats['count']:.2f} "
                f"late_total={late_count}",
                flush=True
            )

        # 4. O singura scriere pentru intregul batch
        ok = True

        if points:

            try:

                # Momentul inceperii scrierii
                write_start = time.perf_counter()

                # Scrierea batch-ului in InfluxDB
                write_api.write(
                    bucket=INFLUX_BUCKET,
                    record=points
                )

                # Calcularea duratei scrierii
                write_duration = (
                    time.perf_counter() - write_start
                ) * 1000

                # Identificarea scrierilor lente
                if write_duration > SLOW_WRITE_THRESHOLD_MS:

                    print(
                        f"[SLOW WRITE] points={len(points)} "
                        f"duration={write_duration:.2f} ms",
                        flush=True
                    )

            except Exception as e:

                ok = False

                print(
                    f"[INFLUX ERROR] {e}",
                    flush=True
                )

        # Timestamp dupa finalizarea scrierii
        ts_written = time.time()

        # 5. Inregistrarea mesajelor in logurile CSV
        for message, data, was_valid in rows:

            log_row(
                message,
                data,
                ts_consumed,
                ts_written if (was_valid and ok) else None
            )

        # 6. Salvarea offset-urilor dupa procesare
        if ok:

            for message, data, was_valid in rows:

                consumer.store_offsets(
                    message=message
                )

        else:

            raise RuntimeError(
                "InfluxDB write failed; offsets not advanced"
            )


finally:

    # Inchiderea conexiunilor
    consumer.close()

    influx_client.close()

    print(
        "Stream Processor stopped!",
        flush=True
    )
