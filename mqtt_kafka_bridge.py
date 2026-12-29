import json
import time
import argparse

from collections import deque

from paho.mqtt import client as mqtt_client
from confluent_kafka import Producer, KafkaException

import config

from measurement.msglog import MsgLog
from telemetry_codec import decode, encode, SERIALIZATION
from delivery_config import SEMANTICS, get_producer_config


LOG = MsgLog("bridge")


# Configurarea argumentelor
parser = argparse.ArgumentParser(
    description="MQTT to Kafka Bridge"
)

parser.add_argument(
    "--mqtt-host",
    type=str,
    default=config.MQTT_BROKER
)

parser.add_argument(
    "--kafka-brokers",
    type=str,
    default=config.KAFKA_BOOTSTRAP_SERVERS[0]
)

args = parser.parse_args()


# Configurarea producer-ului Kafka
producer_config = get_producer_config(
    args.kafka_brokers
)

producer = Producer(producer_config)


# Configurarea batch-urilor bridge-ului
BATCH_SIZE = 100

BATCH_INTERVAL = 0.05

pending = deque()

subscribed = False

transaction_open = False


def decode_mqtt_payload(raw_payload: bytes) -> dict:
    """Decodare agnostica: accepta JSON (implicit) sau Avro (fallback)."""
    try:
        return json.loads(raw_payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return decode(raw_payload, mode="avro")


def acknowledge(client, mid, qos):

    if qos > 0:

        result = client.ack(mid, qos)

        if result != mqtt_client.MQTT_ERR_SUCCESS:

            raise RuntimeError(
                f"MQTT ACK failed: {result}"
            )


# Callback pentru conectarea MQTT
def on_connect(
    client,
    userdata,
    flags,
    reason_code,
    properties
):

    global subscribed

    subscribed = False

    if reason_code.is_failure:

        raise RuntimeError(
            f"MQTT connection failed: {reason_code}"
        )

    client.subscribe(
        "smartcity/#",
        qos=config.DEFAULT_QOS
    )


# Callback pentru confirmarea abonarii
def on_subscribe(
    client,
    userdata,
    mid,
    reason_code_list,
    properties
):

    global subscribed

    if any(
        code.is_failure
        for code in reason_code_list
    ):

        raise RuntimeError(
            "MQTT subscription failed"
        )

    subscribed = True

    print("[BRIDGE READY]", flush=True)


# Primirea mesajelor MQTT
def on_message(client, userdata, msg):

    ts_bridge = time.time()

    data = decode_mqtt_payload(msg.payload)

    data["ts_bridge"] = ts_bridge

    LOG.write(
        data.get("device_id"),
        data.get("seq"),
        ts_bridge,
        int(msg.dup)
    )

    kafka_topic = (
        f"telemetry-{data.get('zone_id', 'default')}"
    )

    payload = encode(data)

    key = data["device_id"].encode("utf-8")

    # At-most-once:
    # confirmarea MQTT se face inaintea livrarii Kafka
    if SEMANTICS == "at-most-once":

        acknowledge(
            client,
            msg.mid,
            msg.qos
        )

    # Adaugarea mesajului in coada bridge-ului
    pending.append({
        "topic": kafka_topic,
        "key": key,
        "payload": payload,
        "mid": msg.mid,
        "qos": msg.qos
    })


# Confirmarea unei tranzactii Kafka
def commit_transaction_with_retry():

    global transaction_open

    deadline = time.monotonic() + 35

    while True:

        remaining = deadline - time.monotonic()

        if remaining <= 0:

            raise RuntimeError(
                "Kafka transaction commit timeout"
            )

        try:

            producer.commit_transaction(
                min(5.0, remaining)
            )

            transaction_open = False

            return

        except KafkaException as error:

            kafka_error = error.args[0]

            if kafka_error.txn_requires_abort():

                raise

            if kafka_error.retriable():

                time.sleep(0.1)

                continue

            raise


# Transmiterea unui batch
def send_batch(client):

    global transaction_open

    if not pending:

        return

    batch = []

    while pending and len(batch) < BATCH_SIZE:

        batch.append(
            pending.popleft()
        )

    failures = []

    def delivery_report(err, message):

        if err is not None:

            failures.append(str(err))

            print(
                f"[KAFKA DELIVERY ERROR] {err}",
                flush=True
            )

    try:

        # Inceperea tranzactiei pentru exactly-once (doar la nivel Kafka;
        # nu garanteaza EOS end-to-end pana in InfluxDB)
        if SEMANTICS == "exactly-once":

            producer.begin_transaction()

            transaction_open = True

        # Trimiterea mesajelor catre Kafka
        for item in batch:

            while True:

                try:

                    producer.produce(
                        topic=item["topic"],
                        key=item["key"],
                        value=item["payload"],
                        on_delivery=delivery_report
                    )

                    producer.poll(0)

                    break

                except BufferError:

                    producer.poll(0.1)

        # Confirmarea tranzactiei
        if SEMANTICS == "exactly-once":

            commit_transaction_with_retry()

        else:

            remaining = producer.flush(30)

            if remaining > 0:

                raise RuntimeError(
                    f"Kafka flush timeout: {remaining} messages"
                )

        # At-least-once si exactly-once:
        # confirmarea MQTT se face numai dupa succesul Kafka
        if SEMANTICS != "at-most-once":

            if failures:

                raise RuntimeError(
                    f"Kafka delivery failures: {failures}"
                )

            for item in batch:

                acknowledge(
                    client,
                    item["mid"],
                    item["qos"]
                )

    except Exception:

        if transaction_open:

            try:

                producer.abort_transaction(15)

            finally:

                transaction_open = False

        raise


# Initializarea bridge-ului
def run_bridge():

    global subscribed

    print(
        f"Delivery semantics: {SEMANTICS}",
        flush=True
    )

    print(
        f"Kafka serialization: {SERIALIZATION}",
        flush=True
    )

    # Initializarea suportului tranzactional Kafka
    if SEMANTICS == "exactly-once":

        print(
            "Initializing Kafka transactions...",
            flush=True
        )

        producer.init_transactions(60)

        print(
            "Kafka transactions initialized!",
            flush=True
        )

    # Client MQTT cu confirmare manuala
    client = mqtt_client.Client(
        callback_api_version=(
            mqtt_client.CallbackAPIVersion.VERSION2
        ),
        client_id="mqtt-kafka-bridge",
        clean_session=False,
        manual_ack=True
    )

    client.on_connect = on_connect

    client.on_subscribe = on_subscribe

    client.on_message = on_message

    client.connect(
        args.mqtt_host,
        config.MQTT_PORT,
        keepalive=60
    )

    last_batch = time.monotonic()

    try:

        while True:

            result = client.loop(
                timeout=0.02
            )

            if result != mqtt_client.MQTT_ERR_SUCCESS:

                raise RuntimeError(
                    f"MQTT loop error: {result}"
                )

            elapsed = (
                time.monotonic() - last_batch
            )

            if pending and (
                len(pending) >= BATCH_SIZE
                or elapsed >= BATCH_INTERVAL
            ):

                send_batch(client)

                last_batch = time.monotonic()

    finally:

        if transaction_open:

            try:

                producer.abort_transaction(10)

            except Exception as error:

                print(
                    f"Transaction abort error: {error}",
                    flush=True
                )

        client.disconnect()

        remaining = producer.flush(5)

        print(
            f"Mesaje ramase in coada Kafka: {remaining}",
            flush=True
        )


if __name__ == "__main__":

    run_bridge()