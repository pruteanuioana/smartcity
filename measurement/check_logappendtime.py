
import argparse
import time
import uuid

from confluent_kafka import (
    Consumer,
    Producer,
    KafkaException,
    TIMESTAMP_LOG_APPEND_TIME
)

# Argumente de configurare
ap = argparse.ArgumentParser()

ap.add_argument(
    "--brokers",
    default="kafka:29092,kafka2:29092,kafka3:29092"
)

ap.add_argument(
    "--topic",
    default="c-logappendtime-test"
)

args = ap.parse_args()

# Timestamp fals, cu o ora in trecut
fake_ts_ms = int(
    (time.time() - 3600) * 1000
)

# Identificator unic pentru test
tag = uuid.uuid4().hex[:8]

# Configurare Kafka Producer
producer = Producer({
    "bootstrap.servers": args.brokers,
    "acks": "all"
})

t_send = []
delivery_errors = []


# Verificarea confirmarilor de livrare
def delivery_report(err, message):

    if err is not None:

        delivery_errors.append(err)

        print(
            f"[DELIVERY ERROR] {err}",
            flush=True
        )


# 1. Transmiterea celor 3 mesaje
for i in range(3):

    t_send.append(time.time())

    producer.produce(
        topic=args.topic,
        value=f"{tag}-{i}".encode("utf-8"),
        timestamp=fake_ts_ms,
        on_delivery=delivery_report
    )

    remaining = producer.flush(30)

    if remaining != 0 or delivery_errors:

        raise RuntimeError(
            "Trimiterea mesajului de test a esuat"
        )


# 2. Configurare Kafka Consumer
consumer = Consumer({
    "bootstrap.servers": args.brokers,
    "group.id": f"c-ts-test-{tag}",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.auto.offset.store": False
})

consumer.subscribe([args.topic])

ok = 0
seen = set()

deadline = time.monotonic() + 15

try:

    # 3. Receptionarea mesajelor de test
    while (
        len(seen) < 3
        and time.monotonic() < deadline
    ):

        msg = consumer.poll(timeout=1.0)

        if msg is None:

            continue

        if msg.error():

            raise KafkaException(msg.error())

        value = msg.value().decode("utf-8")

        # Ignoram mesajele testelor anterioare
        if not value.startswith(f"{tag}-"):

            continue

        i = int(value.split("-")[1])

        if i not in (0, 1, 2) or i in seen:

            continue

        seen.add(i)

        # 4. Citirea timestamp-ului Kafka
        timestamp_type, timestamp_ms = msg.timestamp()

        append_s = timestamp_ms / 1000.0

        delta_ms = (
            append_s - t_send[i]
        ) * 1000

        # Verificarea tipului de timestamp
        is_lat = (
            timestamp_type == TIMESTAMP_LOG_APPEND_TIME
        )

        good = (
            is_lat
            and abs(delta_ms) < 5000
        )

        ok += int(good)

        print(
            f"msg {i}: "
            f"timestamp_type={timestamp_type} "
            f"({'LogAppendTime' if is_lat else 'Not LogAppendTime'}), "
            f"append - send = {delta_ms:.1f} ms "
            f"-> {'OK' if good else 'FAIL'}",
            flush=True
        )

finally:

    consumer.close()


# 5. Rezultatul final
if ok == 3:

    print(
        "RESULT: PASS - broker uses LogAppendTime"
    )

else:

    print(
        f"RESULT: FAIL ({ok}/3 ok, "
        f"{len(seen)}/3 received)"
    )

    raise SystemExit(1)
