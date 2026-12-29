
import argparse
import subprocess
import sys
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "run_one.py"

SEEDS = [1, 2, 3, 4, 5]
DURATION = 120

RUNS = []


def add_run(
    group,
    path,
    devices,
    seed,
    partitions=6,
    serialization="json",
    semantics="at-least-once",
    fault=False
):
    shards = (devices + 99) // 100 if path == "mqtt" else 1

    RUNS.append({
        "group": group,
        "path": path,
        "devices": devices,
        "seed": seed,
        "partitions": partitions,
        "serialization": serialization,
        "semantics": semantics,
        "shards": shards,
        "fault": fault
    })


# EXPERIMENT 1: MQTT vs Direct Kafka
# 30 runs

for devices in [100, 300, 1000]:
    for path in ["mqtt", "direct"]:
        for seed in SEEDS:
            add_run("scale", path, devices, seed)


# EXPERIMENT 2: Kafka partitions
# 10 additional runs
# Baseline: 6 partitions from experiment 1

for partitions in [3, 12]:
    for seed in SEEDS:
        add_run(
            "partitions",
            "mqtt",
            1000,
            seed,
            partitions=partitions
        )


# EXPERIMENT 3: JSON vs Avro
# 5 additional runs
# JSON baseline from experiment 1

for seed in SEEDS:
    add_run(
        "serialization",
        "mqtt",
        1000,
        seed,
        serialization="avro"
    )


# EXPERIMENT 4: Fault Injection
# 15 runs

for semantics in [
    "at-most-once",
    "at-least-once",
    "exactly-once"
]:
    for seed in SEEDS:
        add_run(
            "fault",
            "mqtt",
            300,
            seed,
            semantics=semantics,
            fault=True
        )


def build_command(run, campaign):

    run_id = (
        f"{campaign}_{run['group']}"
        f"_{run['path']}"
        f"_d{run['devices']}"
        f"_p{run['partitions']}"
        f"_s{run['seed']}"
        f"_{run['serialization']}"
        f"_g{run['shards']}"
        f"_{run['semantics']}"
    )

    if run["fault"]:
        run_id += "_fault60-10"

    cmd = [
        sys.executable,
        str(SCRIPT),
        run["path"],
        str(run["devices"]),
        str(run["seed"]),
        "--partitions",
        str(run["partitions"]),
        "--duration",
        str(DURATION),
        "--serialization",
        run["serialization"],
        "--semantics",
        run["semantics"],
        "--publisher-shards",
        str(run["shards"]),
        "--run-id",
        run_id
    ]

    if run["fault"]:
        cmd.extend([
            "--fault-at", "60",
            "--fault-duration", "10",
            "--fault-broker", "kafka2"
        ])

    return run_id, cmd


def is_completed(run_id):

    result_dir = ROOT / "results" / run_id

    required_files = [
        "kpi.json",
        "latency_cdf.png",
        "e2e_latency_time.png",
        "throughput_time.png",
        "lag_time.png"
    ]

    return all(
        (result_dir / filename).is_file()
        for filename in required_files
    )


def main():

    parser = argparse.ArgumentParser(
        description="SmartCity experiment matrix"
    )

    parser.add_argument(
        "--group",
        choices=[
            "all",
            "scale",
            "partitions",
            "serialization",
            "fault"
        ],
        default="all"
    )

    parser.add_argument(
        "--campaign",
        default="final_v1"
    )

    parser.add_argument(
        "--execute",
        action="store_true"
    )

    args = parser.parse_args()

    if not re.fullmatch(r"[A-Za-z0-9_-]+", args.campaign):
        parser.error("Invalid campaign name.")

    selected = [
        run for run in RUNS
        if args.group == "all"
        or run["group"] == args.group
    ]

    print("=" * 60)
    print("SMART CITY - EXPERIMENT MATRIX")
    print(f"Campaign: {args.campaign}")
    print(f"Experiments: {len(selected)}")
    print(f"Duration per run: {DURATION}s")
    print(f"Execution enabled: {args.execute}")
    print("=" * 60, flush=True)

    for index, run in enumerate(selected, start=1):

        run_id, command = build_command(
            run,
            args.campaign
        )

        print(
            f"\n[{index}/{len(selected)}] {run_id}",
            flush=True
        )

        if not args.execute:
            print(subprocess.list2cmdline(command))
            continue

        if is_completed(run_id):
            print("[SKIP] Experiment already completed.")
            continue

        if (
            (ROOT / "logs" / run_id).exists()
            or (ROOT / "results" / run_id).exists()
        ):
            raise RuntimeError(
                f"Incomplete previous run: {run_id}. "
                "Archive its folders before retrying."
            )

        try:
            subprocess.run(
                command,
                cwd=ROOT,
                check=True
            )

            if not is_completed(run_id):
                raise RuntimeError(
                    f"Missing results for {run_id}"
                )

            print("[OK] Experiment completed.")

        except subprocess.CalledProcessError:
            print(f"[ERROR] Experiment failed: {run_id}")
            raise

    print("\n" + "=" * 60)

    if args.execute:
        print("EXPERIMENT MATRIX COMPLETED")
    else:
        print("DRY RUN COMPLETED")
        print("No experiments were executed.")

    print("=" * 60)


if __name__ == "__main__":
    main()
