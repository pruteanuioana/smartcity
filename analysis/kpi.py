"""
KPI computation for one Smart City experiment.

Usage:

python analysis/kpi.py logs/RUN_ID

Includes:
- Segment and end-to-end latency
- Throughput
- Message loss and duplicates
- Out-of-order and late messages
- Consumer lag
- Fault injection and recovery time
"""

import argparse
import glob
import json
import os

import numpy as np
import pandas as pd


KEY = ["device_id", "seq"]

P99_MIN_SAMPLES = 1000

RECOVERY_CONSECUTIVE_SAMPLES = 5

RECOVERY_MAX_SAMPLE_GAP_S = 2.5


# Incarcarea fisierelor CSV
def load(run_dir, component):

    files = sorted(
        glob.glob(
            os.path.join(
                run_dir,
                f"{component}_*.csv"
            )
        )
    )

    if not files:

        return None

    return pd.concat(
        [pd.read_csv(f) for f in files],
        ignore_index=True
    )


# Calcularea statisticilor de latenta
def stats_ms(series):

    s = (
        series.dropna().to_numpy()
        * 1000.0
    )

    if len(s) == 0:

        return {"n": 0}

    return {
        "n": int(len(s)),
        "mean": float(s.mean()),
        "p50": float(np.percentile(s, 50)),
        "p95": float(np.percentile(s, 95)),
        "p99": (
            float(np.percentile(s, 99))
            if len(s) >= P99_MIN_SAMPLES
            else None
        ),
        "max": float(s.max())
    }


# Calcularea procentelor
def percentage(count, total):

    if total == 0:

        return None

    return 100.0 * count / total


# Incarcarea metadatelor JSON
def load_json(path, default=None):

    if not os.path.exists(path):

        return default

    with open(path, "r") as f:

        return json.load(f)


# Calcularea indicatorilor din timpul defectarii
def compute_fault_metrics(
    run_dir,
    meta,
    sent_w,
    proc_w,
    written,
    lag_samples,
    w_start,
    w_end
):

    result = {
        "fault_observed": False,
        "fault_actual_start_ts": None,
        "fault_actual_restart_ts": None,
        "fault_observed_stop_interval_s": None,
        "fault_window_sent": None,
        "fault_window_delivered": None,
        "fault_window_lost_pct": None,
        "fault_window_dup_pct": None,
        "fault_window_end_to_end_lost_pct": None,
        "baseline_lag_p95_records": None,
        "recovery_time_s": None,
        "recovery_confirmation_time_s": None,
        "recovery_observed": None,
        "recovery_status": "no_fault"
    }

    events = load_json(
        os.path.join(run_dir, "fault_events.json")
    )

    if not events:

        if meta.get("fault_enabled"):

            result["recovery_status"] = (
                "fault_events_missing"
            )

        return result

    stop_ts = events.get("stop_requested_ts")

    restart_ts = events.get("restart_completed_ts")

    if stop_ts is None or restart_ts is None:

        result["recovery_status"] = (
            "incomplete_fault_events"
        )

        return result

    result["fault_observed"] = True

    result["fault_actual_start_ts"] = stop_ts

    result["fault_actual_restart_ts"] = restart_ts

    result["fault_observed_stop_interval_s"] = (
        events.get("observed_stop_interval_s")
    )

    # Mesajele generate in intervalul defectarii
    fault_sent = sent_w[
        (sent_w.ts_device >= stop_ts)
        & (sent_w.ts_device <= restart_ts)
    ]

    fault_keys = fault_sent[KEY].drop_duplicates()

    fault_proc = proc_w.merge(
        fault_keys,
        on=KEY,
        how="inner"
    )

    fault_written = written.merge(
        fault_keys,
        on=KEY,
        how="inner"
    )

    n_fault_sent = len(fault_keys)

    n_fault_delivered = len(
        fault_proc[KEY].drop_duplicates()
    )

    n_fault_written = len(
        fault_written[KEY].drop_duplicates()
    )

    fault_duplicates = (
        len(fault_proc)
        - n_fault_delivered
    )

    result["fault_window_sent"] = n_fault_sent

    result["fault_window_delivered"] = (
        n_fault_delivered
    )

    result["fault_window_lost_pct"] = percentage(
        n_fault_sent - n_fault_delivered,
        n_fault_sent
    )

    result["fault_window_dup_pct"] = percentage(
        fault_duplicates,
        n_fault_delivered
    )

    result["fault_window_end_to_end_lost_pct"] = (
        percentage(
            n_fault_sent - n_fault_written,
            n_fault_sent
        )
    )

    # Calcularea recuperarii dupa repornire
    if lag_samples is None or lag_samples.empty:

        result["recovery_status"] = (
            "lag_samples_missing"
        )

        return result

    # Folosim numai esantioanele complete.
    # Esantioanele cu partitii lipsa ar putea
    # subestima lag-ul in timpul defectarii.
    expected_partitions = (
        int(meta.get("partitions", 6))
        * int(meta.get("topic_count", 3))
    )

    L = lag_samples.dropna(
        subset=[
            "ts",
            "topic",
            "partition",
            "lag_records"
        ]
    ).copy()

    L = L[
        L.lag_records >= 0
    ]

    L = L.drop_duplicates(
        ["ts", "topic", "partition"]
    )

    grouped = L.groupby("ts").lag_records.agg(
        ["sum", "count"]
    )

    complete_samples = grouped[
        grouped["count"] == expected_partitions
    ]["sum"].sort_index()

    if complete_samples.empty:

        result["recovery_status"] = (
            "complete_lag_samples_missing"
        )

        return result

    # Lag-ul de referinta in ultimele 20 secunde
    # inaintea defectarii, fara warm-up.
    baseline_start = max(
        w_start,
        stop_ts - 20.0
    )

    baseline = complete_samples[
        (complete_samples.index >= baseline_start)
        & (complete_samples.index < stop_ts)
    ]

    if len(baseline) < 5:

        result["recovery_status"] = (
            "insufficient_baseline"
        )

        return result

    # Pragul de recuperare: p95 al lag-ului de referinta
    baseline_threshold = float(
        np.percentile(
            baseline.values,
            95
        )
    )

    result["baseline_lag_p95_records"] = (
        baseline_threshold
    )

    # Mostrele dupa repornire, inainte de finalul
    # ferestrei de masurare
    post_restart = complete_samples[
        (complete_samples.index >= restart_ts)
        & (complete_samples.index <= w_end)
    ]

    consecutive = 0

    first_recovery_ts = None

    previous_ts = None

    result["recovery_observed"] = False

    result["recovery_status"] = (
        "not_recovered_in_measurement_window"
    )

    for ts, lag_value in post_restart.items():

        # O pauza mare intre esantioane intrerupe
        # seria de esantioane consecutive.
        if (
            previous_ts is not None
            and ts - previous_ts > RECOVERY_MAX_SAMPLE_GAP_S
        ):

            consecutive = 0

            first_recovery_ts = None

        previous_ts = ts

        if lag_value <= baseline_threshold:

            if consecutive == 0:

                first_recovery_ts = ts

            consecutive += 1

            if consecutive >= RECOVERY_CONSECUTIVE_SAMPLES:

                result["recovery_observed"] = True

                result["recovery_status"] = "recovered"

                result["recovery_time_s"] = float(
                    first_recovery_ts - restart_ts
                )

                result["recovery_confirmation_time_s"] = float(
                    ts - restart_ts
                )

                break

        else:

            consecutive = 0

            first_recovery_ts = None

    return result


# Calcularea KPI-urilor pentru un experiment
# Wire KPI: bytes from Ethernet frame.len, in the same time interval.
# Denominator: unique telemetry messages observed by the consumer with
# Kafka append timestamp in this interval (not the generated-message cohort).
def compute_wire_metrics(run_dir, path, proc, w_start, w_end):
    out = {
        "wire_capture_status": "not_applicable" if path == "direct" else "not_captured",
        "wire_scope": None,
        "wire_capture_drops": None,
        "wire_frames": None,
        "wire_bytes_total": None,
        "wire_bytes_to_kafka": None,
        "wire_bytes_from_kafka": None,
        "wire_kafka_messages": None,
        "wire_bytes_per_message": None
    }
    if path != "mqtt":
        return out
    meta = load_json(os.path.join(run_dir, "wire_capture.json"))
    frames_path = os.path.join(run_dir, "kafka_wire.tsv")
    if meta is None:
        return out
    out["wire_scope"] = meta.get("scope")
    drops = meta.get("reported_capture_drops")
    out["wire_capture_drops"] = drops
    if (meta.get("dumpcap_exit_code") != 0 or
            meta.get("ready_ts") is None or
            meta["ready_ts"] > w_start or
            meta.get("stop_requested_ts", 0) < w_end or
            not os.path.isfile(frames_path)):
        out["wire_capture_status"] = "incomplete"
        return out
    if drops is not None and drops > 0:
        out["wire_capture_status"] = "dropped_frames"
        return out
    frames = pd.read_csv(frames_path, sep="\t")
    columns = ["frame.time_epoch", "frame.len", "tcp.srcport", "tcp.dstport"]
    if not set(columns).issubset(frames.columns):
        out["wire_capture_status"] = "invalid_fields"
        return out
    for col in columns:
        frames[col] = pd.to_numeric(frames[col], errors="coerce")
    window_frames = frames.loc[
        frames["frame.time_epoch"].between(w_start, w_end)
    ]
    if window_frames.empty or window_frames[columns].isna().any().any():
        out["wire_capture_status"] = "empty_or_invalid_window"
        return out
    tx = int(window_frames.loc[window_frames["tcp.dstport"] == 29092, "frame.len"].sum())
    rx = int(window_frames.loc[window_frames["tcp.srcport"] == 29092, "frame.len"].sum())
    total = int(window_frames["frame.len"].sum())
    if tx + rx != total:
        out["wire_capture_status"] = "unexpected_port"
        return out
    appended = proc.loc[proc.ts_kafka_append.between(w_start, w_end)]
    messages = len(appended.drop_duplicates(KEY))
    out.update({
        "wire_capture_status": (
            "no_messages" if not messages else
            ("ok" if drops == 0 else "drop_count_unknown")
        ),
        "wire_frames": int(len(window_frames)),
        "wire_bytes_total": total,
        "wire_bytes_to_kafka": tx,
        "wire_bytes_from_kafka": rx,
        "wire_kafka_messages": messages,
        "wire_bytes_per_message": total / messages if messages else None
    })
    return out


def compute(
    run_dir,
    warmup=20.0,
    tail=5.0,
    lateness=5.0,
    window=60.0
):

    # Incarcarea metadatelor experimentului
    meta = load_json(
        os.path.join(run_dir, "meta.json"),
        {}
    )

    meta.setdefault(
        "run_id",
        os.path.basename(
            os.path.normpath(run_dir)
        )
    )

    # Incarcarea mesajelor generate
    sent = load(
        run_dir,
        "publisher"
    )

    path = "mqtt"

    if sent is None:

        sent = load(
            run_dir,
            "direct"
        )

        path = "direct"

    if sent is None or sent.empty:

        raise SystemExit(
            f"No publisher or direct messages in {run_dir}"
        )

    meta.setdefault(
        "path",
        path
    )

    # Incarcarea datelor processor-ului
    proc = load(
        run_dir,
        "processor"
    )

    if proc is None:

        raise SystemExit(
            f"No processor CSV files in {run_dir}"
        )

    # Incarcarea datelor bridge-ului
    bridge = load(
        run_dir,
        "bridge"
    )

    # 1. Fereastra de masurare
    t0 = sent.ts_device.min()

    t_last = sent.ts_device.max()

    w_start = t0 + warmup

    w_end = t_last - tail

    w_len = w_end - w_start

    if w_len <= 0:

        raise ValueError(
            "Measurement window is empty"
        )

    sent_w = sent[
        (sent.ts_device >= w_start)
        & (sent.ts_device <= w_end)
    ]

    sent_keys = sent_w[KEY].drop_duplicates()

    proc_w = proc.merge(
        sent_keys,
        on=KEY,
        how="inner"
    )

    proc_w = proc_w.sort_values(
        [
            "ts_consumed",
            "partition",
            "offset"
        ]
    )

    # Prima livrare catre consumer
    first = proc_w.drop_duplicates(
        KEY,
        keep="first"
    )

    # Prima scriere reusita in InfluxDB
    written = (
        proc_w
        .dropna(subset=["ts_written"])
        .sort_values("ts_written")
        .drop_duplicates(KEY, keep="first")
    )

    # 2. Latente pe segmente
    lat = {}

    if path == "mqtt":

        lat["device_to_bridge"] = stats_ms(
            first.ts_bridge
            - first.ts_device
        )

        lat["bridge_to_kafka"] = stats_ms(
            first.ts_kafka_append
            - first.ts_bridge
        )

    else:

        lat["device_to_kafka"] = stats_ms(
            first.ts_kafka_append
            - first.ts_device
        )

    lat["kafka_to_consumer"] = stats_ms(
        first.ts_consumed
        - first.ts_kafka_append
    )

    lat["consumer_to_written"] = stats_ms(
        written.ts_written
        - written.ts_consumed
    )

    lat["end_to_end"] = stats_ms(
        written.ts_written
        - written.ts_device
    )

    # 3. Throughput
    n_sent = len(sent_keys)

    n_delivered = len(first)

    n_written = len(written)

    offered = n_sent / w_len

    offered_kbps = (
        sent_w.drop_duplicates(KEY)
        .payload_bytes.sum()
        * 8 / 1000 / w_len
    )

    tw = written[
        (written.ts_written >= w_start)
        & (written.ts_written <= w_end)
    ]

    throughput = len(tw) / w_len

    # 4. Pierderi si duplicate
    lost = n_sent - n_delivered

    end_to_end_lost = n_sent - n_written

    dup_rows = len(proc_w) - n_delivered

    not_written = n_delivered - n_written

    bridge_dup_pct = None

    bridge_missing_pct = None

    if bridge is not None:

        b_w = bridge.merge(
            sent_keys,
            on=KEY,
            how="inner"
        )

        b_unique = len(
            b_w.drop_duplicates(KEY)
        )

        bridge_dup_pct = percentage(
            len(b_w) - b_unique,
            b_unique
        )

        bridge_missing_pct = percentage(
            n_sent - b_unique,
            n_sent
        )

    # 5. Out-of-order
    if n_delivered > 0:

        prev_max = (
            first.groupby("device_id")
            .seq.cummax()
            .groupby(first.device_id)
            .shift(1)
        )

        ooo = int(
            (first.seq < prev_max).sum()
        )

    else:

        ooo = 0

    # 6. Mesaje late
    if n_delivered > 0:

        wm = (
            first.ts_device.cummax().shift(1)
            - lateness
        )

        window_end = (
            np.floor(
                first.ts_device / window
            ) * window + window
        )

        late = int(
            (window_end <= wm).sum()
        )

    else:

        late = 0

    # 7. Consumer lag
    lag = {}

    lag_samples = None

    lag_path = os.path.join(
        run_dir,
        "lag.csv"
    )

    if os.path.exists(lag_path):

        lag_samples = pd.read_csv(lag_path)

        L = lag_samples.dropna(
            subset=["lag_records"]
        )

        L = L[
            (L.ts >= w_start)
            & (L.ts <= w_end)
        ]

        if len(L):

            expected_partitions = (
                int(meta.get("partitions", 6))
                * int(meta.get("topic_count", 3))
            )

            L = L.drop_duplicates(
                ["ts", "topic", "partition"]
            )

            grouped = L.groupby("ts").lag_records.agg(
                ["sum", "count"]
            )

            total = grouped[
                grouped["count"] == expected_partitions
            ]["sum"].sort_index()

            if len(total):

                slope = (
                    float(
                        np.polyfit(
                            total.index - total.index[0],
                            total.values,
                            1
                        )[0]
                    )
                    if len(total) > 2
                    else None
                )

                lag = {
                    "mean_records": float(total.mean()),
                    "max_records": float(total.max()),
                    "growth_records_per_s": slope
                }

    time_lag_p95 = lat[
        "kafka_to_consumer"
    ].get("p95")

    lag["time_lag_p95_s"] = (
        time_lag_p95 / 1000.0
        if time_lag_p95 is not None
        else None
    )

    # 8. Verificarea LogAppendTime
    lat_share = (
        float(
            (
                proc.kafka_ts_type.astype(str)
                == "LogAppendTime"
            ).mean() * 100.0
        )
        if len(proc)
        else None
    )

    # 9. Fault injection si recovery time
    fault_metrics = compute_fault_metrics(
        run_dir,
        meta,
        sent_w,
        proc_w,
        written,
        lag_samples,
        w_start,
        w_end
    )

    # 10. Rezultatele finale
    kpi = {
        **meta,

        "run_duration_s": t_last - t0,
        "window_s": w_len,
        "warmup_s": warmup,

        "warmup_pct": (
            100.0 * warmup
            / max(t_last - t0, 1e-9)
        ),

        "tail_s": tail,

        "sent": n_sent,
        "delivered_unique": n_delivered,
        "written_unique": n_written,
        "samples": n_delivered,

        "offered_msg_s": offered,
        "offered_kbps": offered_kbps,
        "throughput_msg_s": throughput,

        "lost_pct": percentage(
            lost,
            n_sent
        ),

        "end_to_end_lost_pct": percentage(
            end_to_end_lost,
            n_sent
        ),

        "dup_pct": percentage(
            dup_rows,
            n_delivered
        ),

        "bridge_qos1_dup_pct": bridge_dup_pct,

        "bridge_missing_pct": bridge_missing_pct,

        "not_written_pct": percentage(
            not_written,
            n_delivered
        ),

        "out_of_order_pct": percentage(
            ooo,
            n_delivered
        ),

        "late_pct": percentage(
            late,
            n_delivered
        ),

        "lateness_s": lateness,

        "kafka_value_bytes_mean": (
            float(proc_w.value_bytes.mean())
            if len(proc_w)
            else None
        ),

        "logappendtime_pct": lat_share,

        "latency_ms": lat,

        "lag": lag,

        **fault_metrics,
        **compute_wire_metrics(run_dir, path, proc, w_start, w_end)
    }

    return kpi


# Transformarea KPI-urilor intr-un rand CSV
def flatten(kpi):

    row = {
        k: v
        for k, v in kpi.items()
        if k not in ("latency_ms", "lag")
    }

    for seg, st in kpi["latency_ms"].items():

        for k, v in st.items():

            row[f"lat_{seg}_{k}"] = v

    for k, v in kpi["lag"].items():

        row[f"lag_{k}"] = v

    return row


# Formatarea rezultatelor procentuale
def format_pct(value):

    if value is None:

        return "n/a"

    return f"{value:.3f}%"


# Functia principala
def main():

    ap = argparse.ArgumentParser()

    ap.add_argument(
        "run_dir"
    )

    ap.add_argument(
        "--warmup",
        type=float,
        default=20.0
    )

    ap.add_argument(
        "--tail",
        type=float,
        default=5.0
    )

    ap.add_argument(
        "--lateness",
        type=float,
        default=5.0
    )

    ap.add_argument(
        "--results",
        default="results"
    )

    a = ap.parse_args()

    # Calcularea KPI-urilor
    kpi = compute(
        a.run_dir,
        a.warmup,
        a.tail,
        a.lateness
    )

    out_dir = os.path.join(
        a.results,
        kpi["run_id"]
    )

    os.makedirs(
        out_dir,
        exist_ok=True
    )

    # Salvarea kpi.json
    with open(
        os.path.join(out_dir, "kpi.json"),
        "w"
    ) as f:

        json.dump(
            kpi,
            f,
            indent=2
        )

    # Actualizarea centralizatorului summary.csv
    summary = os.path.join(
        a.results,
        "summary.csv"
    )

    row = pd.DataFrame(
        [flatten(kpi)]
    )

    if os.path.exists(summary):

        old = pd.read_csv(summary)

        row = pd.concat(
            [
                old[
                    old.run_id != kpi["run_id"]
                ],
                row
            ],
            ignore_index=True
        )

    row.to_csv(
        summary,
        index=False
    )

    # Afisarea rezultatelor
    print(
        f"run {kpi['run_id']} "
        f"path={kpi['path']} "
        f"duration {kpi['run_duration_s']:.0f}s, "
        f"warm-up {kpi['warmup_s']:.0f}s "
        f"({kpi['warmup_pct']:.0f}%), "
        f"measured window {kpi['window_s']:.0f}s"
    )

    print(
        f"  offered {kpi['offered_msg_s']:.1f} msg/s "
        f"= {kpi['offered_kbps']:.1f} kbps, "
        f"throughput {kpi['throughput_msg_s']:.1f} msg/s, "
        f"sent {kpi['sent']}, "
        f"samples {kpi['samples']}"
    )

    for seg, st in kpi["latency_ms"].items():

        if st.get("n"):

            p99 = (
                f"{st['p99']:8.1f}"
                if st["p99"] is not None
                else "n/a"
            )

            print(
                f"  {seg:20s} "
                f"p50 {st['p50']:8.1f} "
                f"p95 {st['p95']:8.1f} "
                f"p99 {p99} ms "
                f"(n={st['n']})"
            )

    print(
        f"  lost {format_pct(kpi['lost_pct'])} "
        f"dup {format_pct(kpi['dup_pct'])} "
        f"bridge QoS1 dup "
        f"{format_pct(kpi['bridge_qos1_dup_pct'])} "
        f"out-of-order "
        f"{format_pct(kpi['out_of_order_pct'])} "
        f"late {format_pct(kpi['late_pct'])}"
    )

    print(
        f"  end-to-end loss: "
        f"{format_pct(kpi['end_to_end_lost_pct'])}"
    )

    print(
        f"  messages consumed but not written: "
        f"{format_pct(kpi['not_written_pct'])}"
    )

    print(
        f"  lag: {kpi['lag']}"
    )

    print(f"  wire capture status: {kpi['wire_capture_status']}")
    if kpi.get("wire_bytes_per_message") is not None:
        print(f"  Kafka wire bytes/message: {kpi['wire_bytes_per_message']:.2f} B/msg")
        print(f"  wire bytes: {kpi['wire_bytes_total']}, frames: {kpi['wire_frames']}, "
              f"messages: {kpi['wire_kafka_messages']}")
        print(f"  capture drops: {kpi['wire_capture_drops']}")

    # Rezultatele fault injection
    if kpi.get("fault_enabled"):

        print("\n  === FAULT INJECTION ===")

        print(
            f"  Broker: {kpi.get('fault_broker')}"
        )

        print(
            f"  Fault observed: "
            f"{kpi['fault_observed']}"
        )

        print(
            f"  Fault window messages: "
            f"{kpi['fault_window_sent']}"
        )

        print(
            f"  Fault window loss: "
            f"{format_pct(kpi['fault_window_lost_pct'])}"
        )

        print(
            f"  Fault window duplicates: "
            f"{format_pct(kpi['fault_window_dup_pct'])}"
        )

        print(
            f"  Fault window end-to-end loss: "
            f"{format_pct(kpi['fault_window_end_to_end_lost_pct'])}"
        )

        print(
            f"  Baseline lag p95: "
            f"{kpi['baseline_lag_p95_records']}"
        )

        recovery = kpi["recovery_time_s"]

        if recovery is not None:

            print(
                f"  Recovery time: {recovery:.2f} s"
            )

            print(
                f"  Recovery confirmed after: "
                f"{kpi['recovery_confirmation_time_s']:.2f} s"
            )

        else:

            print(
                f"  Recovery time: not available"
            )

        print(
            f"  Recovery status: "
            f"{kpi['recovery_status']}"
        )

    if not 9.9 <= kpi["warmup_pct"] <= 20.1:

        print(
            f"  WARNING: warm-up is "
            f"{kpi['warmup_pct']:.0f}% of the run"
        )

    if (
        kpi["logappendtime_pct"] is not None
        and kpi["logappendtime_pct"] < 100
    ):

        print(
            f"  WARNING: only "
            f"{kpi['logappendtime_pct']:.1f}% "
            f"of records have LogAppendTime!"
        )

    print(
        f"  -> {out_dir}/kpi.json, {summary}"
    )


if __name__ == "__main__":

    main()
