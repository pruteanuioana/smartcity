import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import time
import uuid


ROOT = os.path.dirname(
    os.path.dirname(
        os.path.abspath(__file__)
    )
)

GROUP = "smartcity-processor"

DEFAULT_TOPICS = (
    "telemetry-zone_1 "
    "telemetry-zone_2 "
    "telemetry-zone_3"
)


# Executarea comenzilor Docker Compose
def dc(env, *args, check=True, capture=False):

    cmd = [
        "docker",
        "compose",
        "--profile",
        "measure",
        *args
    ]

    r = subprocess.run(
        cmd,
        cwd=ROOT,
        env=env,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.STDOUT if capture else None
    )

    if check and r.returncode != 0:

        raise RuntimeError(
            f"command failed: {' '.join(cmd)}\n"
            f"{r.stdout or ''}"
        )

    return r


# Executarea comenzilor Docker
def docker(env, *args, check=True):

    cmd = [
        "docker",
        *args
    ]

    return subprocess.run(
        cmd,
        cwd=ROOT,
        env=env,
        text=True,
        check=check
    )


# Executarea comenzilor Kafka
def kafka(
    env,
    tool,
    *args,
    check=True,
    capture=False
):

    return dc(
        env,
        "exec",
        "-T",
        "kafka",
        f"/opt/kafka/bin/{tool}",
        "--bootstrap-server",
        "kafka:29092",
        *args,
        check=check,
        capture=capture
    )


# Asteptarea initializarii serviciilor
def wait_for(
    what,
    test,
    timeout_s,
    every_s=1.0
):

    print(
        f"--- waiting for {what}",
        flush=True
    )

    t_end = time.monotonic() + timeout_s

    while time.monotonic() < t_end:

        if test():
            return

        time.sleep(every_s)

    raise RuntimeError(
        f"timed out waiting for {what}"
    )


# Salvarea evenimentelor de fault injection
def save_fault_events(log_dir, events):

    file_path = os.path.join(
        log_dir,
        "fault_events.json"
    )

    with open(file_path, "w") as f:

        json.dump(
            events,
            f,
            indent=2
        )


# Executarea intervalului de trafic si fault injection
def run_traffic_interval(
    env,
    duration,
    fault_at,
    fault_duration,
    fault_broker,
    log_dir
):

    traffic_start = time.time()

    start_monotonic = time.monotonic()

    end_monotonic = (
        start_monotonic + duration
    )

    # Experiment fara fault injection
    if fault_at is None:

        time.sleep(duration)

        return

    # Informatii despre experimentul cu defect
    events = {
        "broker": fault_broker,
        "traffic_start_ts": traffic_start,
        "planned_fault_at_s": fault_at,
        "planned_fault_duration_s": fault_duration
    }

    save_fault_events(
        log_dir,
        events
    )

    # Asteptarea momentului de defectare
    time.sleep(
        max(
            0.0,
            start_monotonic + fault_at
            - time.monotonic()
        )
    )

    # Oprirea brusca a brokerului
    print(
        f"[FAULT] Stopping {fault_broker}",
        flush=True
    )

    events["stop_requested_ts"] = time.time()

    save_fault_events(
        log_dir,
        events
    )

    dc(
        env,
        "kill",
        "-s",
        "SIGKILL",
        fault_broker
    )

    events["stop_completed_ts"] = time.time()

    save_fault_events(
        log_dir,
        events
    )

    # Brokerul ramane oprit
    print(
        f"[FAULT] {fault_broker} down "
        f"for {fault_duration} seconds",
        flush=True
    )

    time.sleep(fault_duration)

    # Repornirea brokerului
    print(
        f"[FAULT] Restarting {fault_broker}",
        flush=True
    )

    events["restart_requested_ts"] = time.time()

    save_fault_events(
        log_dir,
        events
    )

    dc(
        env,
        "start",
        fault_broker
    )

    events["restart_completed_ts"] = time.time()

    events["observed_stop_interval_s"] = (
        events["restart_requested_ts"]
        - events["stop_completed_ts"]
    )

    save_fault_events(
        log_dir,
        events
    )

    print(
        f"[FAULT] Start command completed for {fault_broker}",
        flush=True
    )

    # Continuarea experimentului pana la durata stabilita
    remaining = max(
        0.0,
        end_monotonic - time.monotonic()
    )

    print(
        f"--- remaining traffic duration: "
        f"{remaining:.2f}s",
        flush=True
    )

    time.sleep(remaining)

    events["traffic_end_ts"] = time.time()

    save_fault_events(
        log_dir,
        events
    )


# Captura Ethernet virtuala pe interfata bridge-ului (numai Kafka).
class WireCapture:
    def __init__(self, env, log_dir):
        self.env = env
        self.log_dir = log_dir
        self.process = None
        self.ready_ts = None
        self.log_path = os.path.join(log_dir, "wire_capture.log")
        self.pcap_path = os.path.join(log_dir, "kafka_wire.pcapng")

    def start(self):
        # PID-ul ramane cel al dumpcap dupa exec; putem opri captura curat.
        script = (
            'd="$LOG_DIR/$RUN_ID"; mkdir -p "$d"; '
            'echo $$ > "$d/wire_capture.pid"; '
            'exec dumpcap -q -p -i eth0 -f "tcp port 29092" '
            '-s 128 -w "$d/kafka_wire.pcapng"'
        )
        cmd = ["docker", "compose", "--profile", "measure",
               "exec", "-T", "bridge", "sh", "-c", script]
        with open(self.log_path, "wb") as log:
            self.process = subprocess.Popen(
                cmd, cwd=ROOT, env=self.env,
                stdout=log, stderr=subprocess.STDOUT
            )
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"dumpcap stopped early: {self.log_path}")
            with open(self.log_path, encoding="utf-8", errors="replace") as log:
                ready = "File:" in log.read()
            if ready and os.path.isfile(self.pcap_path):
                self.ready_ts = time.time()
                print("[WIRE] Capture ready on bridge eth0 (Kafka TCP 29092)",
                      flush=True)
                return
            time.sleep(0.2)
        raise RuntimeError(f"dumpcap not ready: {self.log_path}")

    def stop(self, analyse_capture=True):
        if self.process is None:
            return
        stop_ts = time.time()
        if self.process.poll() is None:
            dc(self.env, "exec", "-T", "bridge", "sh", "-c",
               'kill -INT "$(cat "$LOG_DIR/$RUN_ID/wire_capture.pid")"',
               check=analyse_capture, capture=True)
            try:
                rc = self.process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.process.terminate()
                self.process.wait(timeout=10)
                raise RuntimeError("Timed out waiting for dumpcap to stop")
        else:
            rc = self.process.returncode
            if analyse_capture:
                raise RuntimeError(f"dumpcap exited before planned stop: {self.log_path}")
        if not analyse_capture:
            return
        if rc != 0:
            raise RuntimeError(f"dumpcap exit code {rc}: {self.log_path}")
        self.stop_ts = stop_ts
        self.capture_rc = rc

    def decode(self):
        # Decodarea are loc dupa oprirea tuturor componentelor masurate.
        script = (
            'd="$LOG_DIR/$RUN_ID"; '
            'tshark -n -r "$d/kafka_wire.pcapng" -T fields '
            '-e frame.time_epoch -e frame.len -e tcp.srcport -e tcp.dstport '
            '-E header=y -E separator=/t > "$d/kafka_wire.tsv"'
        )
        dc(self.env, "run", "--rm", "--no-deps", "--entrypoint", "sh",
           "bridge", "-c", script)
        with open(self.log_path, encoding="utf-8", errors="replace") as log:
            capture_log = log.read()
        match = re.search(r"received/dropped[^\r\n]*?:\s*(\d+)\s*/\s*(\d+)",
                          capture_log, re.IGNORECASE)
        dropped = int(match.group(2)) if match else None
        metadata = {
            "scope": "bridge eth0, TCP port 29092, both directions",
            "ready_ts": self.ready_ts,
            "stop_requested_ts": self.stop_ts,
            "snaplen_bytes": 128,
            "dumpcap_exit_code": self.capture_rc,
            "reported_capture_drops": dropped
        }
        with open(os.path.join(self.log_dir, "wire_capture.json"), "w") as f:
            json.dump(metadata, f, indent=2)
        print(f"[WIRE] Capture saved; capture drops: {dropped}", flush=True)
        if dropped is not None and dropped > 0:
            raise RuntimeError("Capture dropped frames; do not use for wire KPI")


# Executarea unui experiment
def run(
    path,
    devices,
    seed,
    partitions=6,
    duration=120,
    run_id=None,
    serialization="json",
    semantics="at-least-once",
    analyse=True,
    publisher_shards=1,
    fault_at=None,
    fault_duration=10,
    fault_broker="kafka2"
):

    # Validarea parametrilor
    if path not in ("mqtt", "direct"):

        raise ValueError(
            "path must be mqtt or direct"
        )

    if serialization not in ("json", "avro"):

        raise ValueError(
            "serialization must be json or avro"
        )

    if semantics not in (
        "at-most-once",
        "at-least-once",
        "exactly-once"
    ):

        raise ValueError(
            "Invalid delivery semantics"
        )

    if path == "direct" and semantics != "at-least-once":

        raise ValueError(
            "Delivery semantics comparison uses MQTT"
        )

    if devices <= 0 or duration <= 0 or partitions <= 0:

        raise ValueError(
            "devices, duration and partitions must be positive"
        )

    if publisher_shards < 1:

        raise ValueError(
            "publisher_shards must be at least 1"
        )

    if publisher_shards > devices:

        raise ValueError(
            "publisher_shards cannot exceed devices"
        )

    if path == "direct" and publisher_shards != 1:

        raise ValueError(
            "publisher_shards is supported only for MQTT"
        )

    if fault_broker not in (
        "kafka",
        "kafka2",
        "kafka3"
    ):

        raise ValueError(
            "Invalid fault broker"
        )

    if fault_at is not None:

        if fault_at <= 0 or fault_duration <= 0:

            raise ValueError(
                "Invalid fault timing"
            )

        if fault_at + fault_duration >= duration:

            raise ValueError(
                "The experiment must continue after broker restart"
            )

    # Identificator unic pentru experiment
    fault_label = (
        f"_fault{fault_at:g}-{fault_duration:g}"
        if fault_at is not None
        else ""
    )

    run_id = run_id or (
        f"{datetime.datetime.now():%Y%m%d-%H%M%S}"
        f"_{path}_d{devices}_p{partitions}_s{seed}"
        f"_{serialization}_g{publisher_shards}"
        f"_{semantics}"
        f"{fault_label}"
    )

    # Variabile de mediu pentru Docker Compose
    env = {
        **os.environ,
        "RUN_ID": run_id,
        "DEVICES": str(devices),
        "SEED": str(seed),
        "SERIALIZATION": serialization,
        "DELIVERY_SEMANTICS": semantics
    }

    topics = os.environ.get(
        "TOPICS",
        DEFAULT_TOPICS
    ).split()

    log_dir = os.path.join(
        ROOT,
        "logs",
        run_id
    )

    os.makedirs(
        log_dir,
        exist_ok=True
    )

    gen = (
        "publisher"
        if path == "mqtt"
        else "direct"
    )

    publisher_containers = []
    wire_capture = None

    distributed_mqtt = (
        path == "mqtt"
        and publisher_shards > 1
    )

    container_prefix = (
        f"smartcity-pub-{uuid.uuid4().hex[:8]}"
    )

    print(
        f"=== run {run_id} "
        f"(path={path} "
        f"devices={devices} "
        f"seed={seed} "
        f"partitions={partitions} "
        f"duration={duration}s "
        f"serialization={serialization} "
        f"semantics={semantics} "
        f"publisher_shards={publisher_shards})",
        flush=True
    )

    if fault_at is not None:

        print(
            f"Fault enabled: {fault_broker}, "
            f"at {fault_at}s, "
            f"duration {fault_duration}s",
            flush=True
        )

    try:

        # 1. Oprirea infrastructurii existente
        dc(
            env,
            "down",
            "--remove-orphans",
            check=False,
            capture=True
        )

        # Reconstruirea imaginilor Docker
        dc(
            env,
            "build",
            "-q"
        )

        # Pornirea infrastructurii principale
        dc(
            env,
            "up",
            "-d",
            "mqtt",
            "kafka",
            "kafka2",
            "kafka3",
            "influxdb"
        )

        # Asteptarea initializarii Kafka
        wait_for(
            "Kafka",
            lambda: kafka(
                env,
                "kafka-topics.sh",
                "--list",
                check=False,
                capture=True
            ).returncode == 0,
            120,
            2
        )

        # 2. Crearea topicurilor Kafka
        for t in topics:

            kafka(
                env,
                "kafka-topics.sh",
                "--create",
                "--if-not-exists",
                "--topic",
                t,
                "--partitions",
                str(partitions),
                "--replication-factor",
                "3"
            )

        # 3. Pornirea processor-ului si lag sampler-ului
        dc(
            env,
            "up",
            "-d",
            "processor",
            "lag"
        )

        # Pornirea bridge-ului pentru MQTT
        if path == "mqtt":

            dc(
                env,
                "up",
                "-d",
                "bridge"
            )

            def bridge_ready():

                r = dc(
                    env,
                    "logs",
                    "--tail",
                    "50",
                    "bridge",
                    check=False,
                    capture=True
                )

                return (
                    r.returncode == 0
                    and "[BRIDGE READY]" in (r.stdout or "")
                )

            wait_for(
                "MQTT bridge to be ready",
                bridge_ready,
                120,
                2
            )

        # Verificarea starii consumer group
        def group_stable():

            r = kafka(
                env,
                "kafka-consumer-groups.sh",
                "--describe",
                "--group",
                GROUP,
                "--state",
                check=False,
                capture=True
            )

            return (
                r.returncode == 0
                and "Stable" in (r.stdout or "")
            )

        wait_for(
            "consumer group to be Stable",
            group_stable,
            90
        )

        time.sleep(3)

        # Salvarea parametrilor experimentului
        with open(
            os.path.join(log_dir, "meta.json"),
            "w"
        ) as f:

            json.dump(
                {
                    "run_id": run_id,
                    "path": path,
                    "devices": devices,
                    "seed": seed,
                    "partitions": partitions,
                    "topic_count": len(topics),
                    "duration_s": duration,
                    "serialization": serialization,
                    "semantics": semantics,
                    "publisher_shards": publisher_shards,
                    "fault_enabled": fault_at is not None,
                    "fault_at_s": fault_at,
                    "fault_duration_s": (
                        fault_duration
                        if fault_at is not None
                        else None
                    ),
                    "fault_broker": (
                        fault_broker
                        if fault_at is not None
                        else None
                    ),
                    "started": datetime.datetime.now().isoformat(
                        timespec="seconds"
                    )
                },
                f,
                indent=2
            )

        # Aceeasi captura pentru toate rularile MQTT; direct nu are bridge.
        if path == "mqtt":
            wire_capture = WireCapture(env, log_dir)
            wire_capture.start()

        # 4. Pornirea generatorului de trafic
        if distributed_mqtt:

            base_devices = devices // publisher_shards

            remainder = devices % publisher_shards

            offset = 0

            # Moment comun de pornire
            start_at = time.time() + 30

            for shard in range(publisher_shards):

                count = base_devices

                if shard < remainder:

                    count += 1

                container_name = (
                    f"{container_prefix}-{shard + 1}"
                )

                print(
                    f"--- starting publisher {shard + 1}: "
                    f"devices={count}, offset={offset}",
                    flush=True
                )

                publisher_containers.append(
                    container_name
                )

                dc(
                    env,
                    "run",
                    "-d",
                    "--no-deps",
                    "--name",
                    container_name,
                    "publisher",
                    "python",
                    "publisher.py",
                    "--broker",
                    "mqtt",
                    "--num-devices",
                    str(count),
                    "--device-offset",
                    str(offset),
                    "--seed",
                    str(seed),
                    "--start-at",
                    str(start_at)
                )

                offset += count

            if time.time() >= start_at:

                raise RuntimeError(
                    "Publisher containers started too slowly. "
                    "Increase the synchronized start delay."
                )

            wait_time = max(
                0.0,
                start_at - time.time()
            )

            print(
                f"--- synchronized start in "
                f"{wait_time:.2f} seconds",
                flush=True
            )

            time.sleep(wait_time)

            print(
                f"--- {publisher_shards} publishers "
                f"running for {duration}s",
                flush=True
            )

        else:

            print(
                f"--- generator '{gen}' running for {duration}s",
                flush=True
            )

            dc(
                env,
                "up",
                "-d",
                gen
            )

        # 5. Executarea experimentului
        # Cu sau fara fault injection
        run_traffic_interval(
            env,
            duration,
            fault_at,
            fault_duration,
            fault_broker,
            log_dir
        )

        # Oprirea generatorului
        if distributed_mqtt:

            docker(
                env,
                "stop",
                "-t",
                "10",
                *publisher_containers
            )

        else:

            dc(
                env,
                "stop",
                "-t",
                "10",
                gen
            )

        # Asteptarea procesarii mesajelor ramase
        print(
            "--- draining 10 s",
            flush=True
        )

        time.sleep(10)

        if wire_capture is not None:
            wire_capture.stop()

        # Oprirea serviciilor
        dc(
            env,
            "stop",
            "-t",
            "10",
            "bridge",
            "processor",
            "lag"
        )

        if wire_capture is not None:
            wire_capture.decode()
            wire_capture = None

    finally:

        # Oprire de siguranta in caz de eroare / Ctrl+C.
        if wire_capture is not None:
            try:
                wire_capture.stop(analyse_capture=False)
            except Exception as error:
                print(f"[WIRE] Cleanup warning: {error}", flush=True)

        # Salvarea automata a logurilor serviciilor
        try:

            services = ["processor", "lag"]

            if path == "mqtt":

                services.append("bridge")

            diagnostic = dc(
                env,
                "logs",
                "--no-color",
                *services,
                check=False,
                capture=True
            )

            with open(
                os.path.join(log_dir, "services.log"),
                "w",
                encoding="utf-8"
            ) as f:

                f.write(diagnostic.stdout or "")

        except Exception as error:

            print(
                f"Could not save service logs: {error}",
                flush=True
            )

        # Eliminarea containerelor publisher distribuite
        if publisher_containers:

            docker(
                env,
                "rm",
                "-f",
                *publisher_containers,
                check=False
            )

        # Curatarea infrastructurii
        dc(
            env,
            "down",
            "--remove-orphans",
            check=False,
            capture=True
        )

    # 6. Calcularea KPI-urilor si generarea graficelor
    if analyse:

        subprocess.run(
            [
                sys.executable,
                os.path.join("analysis", "kpi.py"),
                os.path.join("logs", run_id)
            ],
            cwd=ROOT,
            check=True
        )

        subprocess.run(
            [
                sys.executable,
                os.path.join("analysis", "plots.py"),
                "run",
                os.path.join("logs", run_id)
            ],
            cwd=ROOT,
            check=True
        )

    print(
        f"=== done: logs/{run_id} "
        f"results/{run_id}",
        flush=True
    )

    return run_id


# Argumentele din linia de comanda
def main():

    ap = argparse.ArgumentParser(
        description="one measured run"
    )

    ap.add_argument(
        "path",
        choices=["mqtt", "direct"]
    )

    ap.add_argument(
        "devices",
        type=int
    )

    ap.add_argument(
        "seed",
        type=int
    )

    ap.add_argument(
        "--partitions",
        type=int,
        default=6
    )

    ap.add_argument(
        "--duration",
        type=int,
        default=120
    )

    ap.add_argument(
        "--run-id"
    )

    ap.add_argument(
        "--serialization",
        choices=["json", "avro"],
        default="json"
    )

    ap.add_argument(
        "--semantics",
        choices=[
            "at-most-once",
            "at-least-once",
            "exactly-once"
        ],
        default="at-least-once"
    )

    ap.add_argument(
        "--publisher-shards",
        type=int,
        default=1
    )

    ap.add_argument(
        "--fault-at",
        type=float,
        default=None
    )

    ap.add_argument(
        "--fault-duration",
        type=float,
        default=10
    )

    ap.add_argument(
        "--fault-broker",
        choices=["kafka", "kafka2", "kafka3"],
        default="kafka2"
    )

    a = ap.parse_args()

    run(
        a.path,
        a.devices,
        a.seed,
        a.partitions,
        a.duration,
        a.run_id,
        a.serialization,
        a.semantics,
        publisher_shards=a.publisher_shards,
        fault_at=a.fault_at,
        fault_duration=a.fault_duration,
        fault_broker=a.fault_broker
    )


if __name__ == "__main__":

    main()
