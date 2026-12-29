
import argparse
import csv
import os
import time

from confluent_kafka import Consumer, TopicPartition
from measurement.msglog import LOG_DIR, RUN_ID

# Argumente de configurare
ap = argparse.ArgumentParser()

ap.add_argument(
    "--brokers",
    default="kafka:29092,kafka2:29092,kafka3:29092"
)

ap.add_argument(
    "--group",
    default="smartcity-processor"
)

ap.add_argument(
    "--exclude-prefix",
    default="__,c-"
)

ap.add_argument(
    "--interval",
    type=float,
    default=1.0
)

args = ap.parse_args()

# Consumer utilizat exclusiv pentru interogarea offset-urilor
probe = Consumer({
    "bootstrap.servers": args.brokers,
    "group.id": args.group,
    "enable.auto.commit": False,
    "enable.auto.offset.store": False,
})

# Directorul experimentului
run_dir = os.path.join(LOG_DIR, RUN_ID)

os.makedirs(
    run_dir,
    exist_ok=True
)

# Fisier CSV
f = open(
    os.path.join(run_dir, "lag.csv"),
    "w",
    newline=""
)

# Fisier separat pentru diagnostic
debug = open(
    os.path.join(run_dir, "lag_debug.log"),
    "w",
    buffering=1
)

w = csv.writer(
    f,
    lineterminator="\n"
)

# Antetul CSV original
w.writerow([
    "ts",
    "topic",
    "partition",
    "end_offset",
    "committed_offset",
    "lag_records"
])

f.flush()


def report(message):

    line = f"[{time.time():.3f}] {message}"

    print(line, flush=True)

    debug.write(line + "\n")
    debug.flush()


report(
    f"Lag sampler started for group={args.group}"
)

try:

    while True:

        t0 = time.time()

        try:

            # Prefixe excluse
            skip = tuple(
                p for p in args.exclude_prefix.split(",")
                if p
            )

            # 1. Interogarea metadatelor Kafka
            metadata = probe.list_topics(
                timeout=2
            )

            tps = []

            for topic, topic_metadata in metadata.topics.items():

                if topic.startswith(skip):
                    continue

                if topic_metadata.error is not None:
                    continue

                for partition in topic_metadata.partitions:

                    tps.append(
                        TopicPartition(
                            topic,
                            partition
                        )
                    )

            if tps:

                report(
                    f"Found {len(tps)} topic partitions"
                )

                # 2. Offset-urile salvate de processor
                committed = probe.committed(
                    tps,
                    timeout=2
                )

                committed_map = {
                    (tp.topic, tp.partition): tp.offset
                    for tp in committed
                    if tp.offset >= 0
                    and getattr(tp, "error", None) is None
                }

                rows = []

                # 3. Obtinerea ultimului offset disponibil
                for tp in tps:

                    low, high = probe.get_watermark_offsets(
                        tp,
                        timeout=2,
                        cached=False
                    )

                    end_offset = high

                    committed_offset = committed_map.get(
                        (tp.topic, tp.partition),
                        ""
                    )

                    # 4. Calcularea consumer lag-ului
                    if committed_offset != "":

                        lag = end_offset - committed_offset

                    else:

                        lag = ""

                    rows.append([
                        t0,
                        tp.topic,
                        tp.partition,
                        end_offset,
                        committed_offset,
                        lag
                    ])

                # 5. Salvarea intregului esantion
                w.writerows(rows)

                f.flush()

                valid_rows = sum(
                    row[-1] != ""
                    for row in rows
                )

                report(
                    f"Sample saved: "
                    f"{len(rows)} rows, "
                    f"{valid_rows} valid lag values"
                )

            else:

                report("No topic partitions found")

        except Exception as e:

            report(
                f"Sample failed: "
                f"{type(e).__name__}: {e}"
            )

        # Interval nominal de esantionare
        time.sleep(
            max(
                0.0,
                args.interval - (time.time() - t0)
            )
        )

finally:

    report("Lag sampler stopped")

    f.close()
    debug.close()
    probe.close()
