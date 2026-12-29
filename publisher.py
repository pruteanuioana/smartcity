import asyncio
import random
import time
import argparse
import sys

from aiomqtt import Client

import config
from measurement.msglog import MsgLog
from telemetry_codec import SERIALIZATION, VALID_SERIALIZATION, encode


LOG = MsgLog("publisher")


# Compatibilitate Windows
if sys.platform == "win32":

    asyncio.set_event_loop_policy(
        asyncio.WindowsSelectorEventLoopPolicy()
    )


# Argumente de configurare
parser = argparse.ArgumentParser(
    description="Async Smart-City Traffic Generator"
)

parser.add_argument(
    "--broker",
    type=str,
    default=config.MQTT_BROKER
)

parser.add_argument(
    "--port",
    type=int,
    default=config.MQTT_PORT
)

parser.add_argument(
    "--num-devices",
    type=int,
    default=100
)

parser.add_argument(
    "--seed",
    type=int,
    default=42
)

# Offset pentru ID-urile dispozitivelor
parser.add_argument(
    "--device-offset",
    type=int,
    default=0
)

# Moment comun de pornire pentru containere
parser.add_argument(
    "--start-at",
    type=float,
    default=None
)

# Formatul de serializare (json / avro)
parser.add_argument(
    "--serialization",
    type=str,
    choices=VALID_SERIALIZATION,
    default=SERIALIZATION
)

# Reduce logarea la consola la rulari mari
parser.add_argument(
    "--quiet",
    action="store_true"
)

args = parser.parse_args()


# Simularea unui dispozitiv
async def simulate_device(
    client,
    device_id: str,
    domain: str,
    zone_id: str,
    seed: int,
    run_start: float,
    burst_offset: float,
    serialization_mode: str,
    quiet: bool
):

    # Generator aleator reproductibil
    rng = random.Random(f"{seed}:{device_id}")

    seq = 0

    # Decalaj initial intre dispozitive
    await asyncio.sleep(
        rng.uniform(0, 2.0)
    )

    topic = (
        f"smartcity/{domain}/{zone_id}/{device_id}"
    )

    while True:

        seq += 1

        now = time.time()

        # Timpul scurs de la inceputul experimentului
        elapsed = time.monotonic() - run_start

        # Burst de 10 secunde la fiecare 60 de secunde
        is_burst_time = (
            (elapsed - burst_offset) % 60
        ) < 10

        # Doar dispozitivele traffic din zone_1
        in_burst_zone = (
            domain == "traffic" and zone_id == "zone_1"
        )

        # Generarea mesajului
        payload = {
            "device_id": device_id,
            "domain": domain,
            "zone_id": zone_id,
            "seq": seq,
            "ts_device": now,
            "value": round(
                rng.uniform(10.0, 100.0),
                2
            )
        }

        encoded_payload = encode(
            payload,
            mode=serialization_mode
        )

        # Inregistrarea incercarii de transmitere
        # Se face INAINTEA confirmarii MQTT
        LOG.write(
            device_id,
            seq,
            zone_id,
            len(encoded_payload),
            payload["ts_device"]
        )

        # Transmiterea mesajului prin MQTT
        await client.publish(
            topic,
            encoded_payload,
            qos=config.DEFAULT_QOS
        )

        if not quiet:
            print(
                f"[SENT] {topic} -> "
                f"seq:{seq} | ts:{payload['ts_device']}"
            )

        # Interval normal sau interval de burst
        sleep_time = (
            0.2
            if is_burst_time and in_burst_zone
            else rng.uniform(1.0, 2.5)
        )

        await asyncio.sleep(sleep_time)


# Pornirea generatorului
async def main():

    serialization_mode = args.serialization.strip().lower()

    print(
        f"Pornire generator: {args.num_devices} dispozitive, "
        f"seed={args.seed}, "
        f"offset={args.device_offset}, "
        f"serialization={serialization_mode}",
        flush=True
    )

    async with Client(
        hostname=args.broker,
        port=args.port,
        timeout=30
    ) as client:

        # Sincronizarea pornirii containerelor
        if args.start_at is not None:

            delay = args.start_at - time.time()

            if delay > 0:

                print(
                    f"Waiting {delay:.2f} seconds "
                    f"for synchronized start",
                    flush=True
                )

                await asyncio.sleep(delay)

            run_start = (
                time.monotonic()
                - max(0.0, time.time() - args.start_at)
            )

        else:

            run_start = time.monotonic()

        # Burst determinat de acelasi seed
        burst_offset = random.Random(
            args.seed
        ).uniform(25, 40)

        print(
            f"Burst offset: {burst_offset:.2f} s",
            flush=True
        )

        tasks = []

        for i in range(args.num_devices):

            # Index global unic pentru fiecare dispozitiv
            global_index = args.device_offset + i

            dev_id = f"dev_{global_index:04d}"

            # Distribuirea pe domenii
            domain = config.DOMAINS[
                global_index % len(config.DOMAINS)
            ]

            # Distribuirea pe zone
            zone = config.ZONES[
                (global_index // len(config.DOMAINS))
                % len(config.ZONES)
            ]

            task = asyncio.create_task(
                simulate_device(
                    client,
                    dev_id,
                    domain,
                    zone,
                    args.seed,
                    run_start,
                    burst_offset,
                    serialization_mode,
                    args.quiet
                )
            )

            tasks.append(task)

        await asyncio.gather(*tasks)


if __name__ == "__main__":

    asyncio.run(main())