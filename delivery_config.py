
import os


SEMANTICS = os.getenv(
    "DELIVERY_SEMANTICS",
    "at-least-once"
)

VALID_SEMANTICS = (
    "at-most-once",
    "at-least-once",
    "exactly-once"
)

if SEMANTICS not in VALID_SEMANTICS:

    raise ValueError(
        f"Unsupported delivery semantics: {SEMANTICS}"
    )


def get_producer_config(
    brokers,
    transactional_id="smartcity-bridge"
):

    config = {
        "bootstrap.servers": brokers,
        "linger.ms": 0,
        "partitioner": "murmur2_random",
        "delivery.timeout.ms": 30000
    }

    if SEMANTICS == "at-most-once":

        config.update({
            "acks": 0,
            "retries": 0,
            "enable.idempotence": False
        })

    elif SEMANTICS == "at-least-once":

        config.update({
            "acks": "all",
            "retries": 2147483647,
            "enable.idempotence": False
        })

    elif SEMANTICS == "exactly-once":

        config.update({
            "acks": "all",
            "retries": 2147483647,
            "enable.idempotence": True,
            "transactional.id": transactional_id,
            "transaction.timeout.ms": 60000,
            "max.in.flight.requests.per.connection": 5
        })

    return config
