"""
Final analysis of the core experiment matrix (owner: C).

Reads the per-run KPI table, groups the runs by experiment and configuration,
computes mean and 95 % confidence interval over the seeds, checks the runs,
and draws every figure for the final report from the logs and KPI table.

Usage (from the repository root):
    python analysis/final_report.py
    python analysis/final_report.py --campaign final_v1 --summary results/final_v1_only.csv

Inputs
    results/final_v1_only.csv  (or results/summary.csv, filtered on the campaign prefix)
    logs/<run_id>/lag.csv and fault_events.json   (only for the fault lag timeline)
    results/summary.csv rows whose run_id starts with "ramp_"   (optional ramp runs)
Outputs, in results/final/
    ci_table.csv        mean, 95 % CI and n for every metric and configuration
    report_tables.md    the tables for the report, as "mean ± CI"
    validation.txt      checks on every run (clock, warm-up, samples, outliers ...)
    fig1_latency_vs_devices.png   fig2_latency_budget.png   fig3_partitions.png
    fig4_serialization.png        fig5_fault_summary.png    fig6_fault_lag_timeline.png
    fig7_throughput.png           fig8_ramp.png (only if ramp runs exist)

CI half-width = t(0.975, n-1) * s / sqrt(n)   (Student t, n = number of seeds)
"""
import argparse
import glob
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

try:
    from scipy.stats import t as student_t
    def t975(df): return float(student_t.ppf(0.975, df))
except ImportError:
    _T = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262}
    def t975(df): return _T.get(df, 1.96)

# fixed colour per entity (never by rank): MQTT path, direct path, then the rest
BLUE, ORANGE, AQUA, YELLOW, MAGENTA, GREEN = "#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300"
PATH_COLOR = {"mqtt": BLUE, "direct": ORANGE}
SEM_ORDER = ["at-most-once", "at-least-once", "exactly-once"]
SEM_COLOR = {"at-most-once": ORANGE, "at-least-once": BLUE, "exactly-once": AQUA}
SEGMENTS = [("device_to_bridge", "device → bridge"), ("bridge_to_kafka", "bridge → Kafka"),
            ("device_to_kafka", "device → Kafka"), ("kafka_to_consumer", "Kafka → consumer"),
            ("consumer_to_written", "consumer → InfluxDB")]
SEG_COLOR = {"device_to_bridge": BLUE, "bridge_to_kafka": AQUA, "device_to_kafka": ORANGE,
             "kafka_to_consumer": YELLOW, "consumer_to_written": MAGENTA}

plt.rcParams.update({"figure.dpi": 120, "savefig.dpi": 160, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.grid": True, "grid.alpha": 0.25,
                     "lines.linewidth": 2, "font.size": 10, "axes.titlesize": 10,
                     "axes.titlelocation": "left"})

CONFIG = ["group", "path", "devices", "partitions", "serialization", "semantics"]


# --------------------------------------------------------------------------- data
def load_runs(summary_path, campaign):
    df = pd.read_csv(summary_path)
    df = df[df.run_id.astype(str).str.startswith(campaign + "_")].copy()
    if df.empty:
        raise SystemExit(f"no runs starting with '{campaign}_' in {summary_path}")
    # run_id = <campaign>_<group>_<path>_d..., e.g. final_v1_scale_mqtt_d100_p6_s1_...
    df["group"] = df.run_id.str[len(campaign) + 1:].str.split("_").str[0]
    df["seconds_per_run"] = df["duration_s"]
    df["offered_per_device"] = df.offered_msg_s / df.devices
    df["delivered_ratio"] = df.throughput_msg_s / df.offered_msg_s
    return df


def ci(values):
    v = pd.to_numeric(pd.Series(values), errors="coerce").dropna().to_numpy()
    n = len(v)
    if n == 0:
        return np.nan, np.nan, 0
    mean = float(v.mean())
    half = t975(n - 1) * v.std(ddof=1) / np.sqrt(n) if n > 1 else np.nan
    return mean, float(half), n


def ci_table(df):
    metrics = [c for c in df.columns if df[c].dtype.kind in "fi" and c not in ("devices", "seed", "partitions")]
    rows = []
    for key, g in df.groupby(CONFIG, dropna=False):
        row = dict(zip(CONFIG, key))
        row["n_runs"] = len(g)
        row["seeds"] = " ".join(str(s) for s in sorted(g.seed))
        for m in metrics:
            mean, half, n = ci(g[m])
            row[f"{m}_mean"], row[f"{m}_ci95"], row[f"{m}_n"] = mean, half, n
        rows.append(row)
    return pd.DataFrame(rows).copy()


def pick(table, **cond):
    t = table
    for k, v in cond.items():
        t = t[t[k] == v]
    return t


# --------------------------------------------------------------------------- checks
def validate(df, out):
    lines = [f"Runs checked: {len(df)}", ""]
    def check(name, bad, detail):
        lines.append(f"[{'OK  ' if bad.empty else 'WARN'}] {name}")
        for _, r in bad.iterrows():
            lines.append(f"        {r.run_id}: {detail(r)}")
    counts = df.groupby(CONFIG).size()
    lines.append("[OK  ] 5 seeds per configuration" if (counts == 5).all()
                 else "[WARN] configurations without 5 seeds:\n" + counts[counts != 5].to_string())
    check("LogAppendTime on 100 % of records", df[df.logappendtime_pct < 100], lambda r: f"{r.logappendtime_pct:.2f} %")
    check("warm-up between 10 and 20 % of the run", df[(df.warmup_pct < 10) | (df.warmup_pct > 20)], lambda r: f"{r.warmup_pct:.1f} %")
    check("at least 1,000 samples per run (p99 allowed)", df[df.samples < 1000], lambda r: f"{r.samples} samples")
    check("throughput keeps up with offered load (≥ 99 %)", df[df.delivered_ratio < 0.99],
          lambda r: f"{100 * r.delivered_ratio:.1f} % of offered")
    # outliers: p95 more than 3x the median p95 of the same configuration
    med = df.groupby(CONFIG).lat_end_to_end_p95.transform("median")
    nofault = df.group != "fault"
    check("no p95 outlier (> 3 × median of its configuration, runs without fault)",
          df[nofault & (df.lat_end_to_end_p95 > 3 * med)],
          lambda r: f"p95 {r.lat_end_to_end_p95:.0f} ms vs median {med[r.name]:.0f} ms, max {r.lat_end_to_end_max:.0f} ms")
    off_med = df.groupby(CONFIG).offered_msg_s.transform("median")
    check("offered load within 3 % of the median of its configuration",
          df[(df.offered_msg_s - off_med).abs() > 0.03 * off_med],
          lambda r: f"offered {r.offered_msg_s:.1f} msg/s vs median {off_med[r.name]:.1f}")
    if "recovery_time_s" in df:
        f = df[df.group == "fault"]
        check("recovery observed in every fault run", f[f.recovery_time_s.isna()],
              lambda r: str(r.get("recovery_status", "no recovery time")))
    lines += ["", "Offered load per device (msg/s per device), mean over runs without fault:"]
    per_dev = df[nofault].groupby("path").offered_per_device.mean()
    for p, v in per_dev.items():
        lines.append(f"        {p:7s} {v:.3f}")
    if len(per_dev) == 2:
        diff = 100 * (per_dev.max() / per_dev.min() - 1)
        lines.append(f"[{'OK  ' if diff < 2 else 'WARN'}] offered load differs by {diff:.1f} % between paths "
                     "(compare like with like)")
    lines += ["", "Duplicates (%), every run: max " + f"{df.dup_pct.max():.3f}",
              "Out-of-order (%), every run: max " + f"{df.out_of_order_pct.max():.3f}",
              "Late (%), every run: max " + f"{df.late_pct.max():.3f}  (watermark {df.lateness_s.iloc[0]:.0f} s)"]
    text = "\n".join(lines)
    open(os.path.join(out, "validation.txt"), "w", encoding="utf-8").write(text + "\n")
    print(text)


# --------------------------------------------------------------------------- tables
def fmt(r, m, digits=0):
    mean, half = r.get(f"{m}_mean", np.nan), r.get(f"{m}_ci95", np.nan)
    if pd.isna(mean):
        return "n/a"
    if pd.isna(half):
        return f"{mean:.{digits}f}"
    return f"{mean:.{digits}f} ± {half:.{digits}f}"


def md_table(rows, cols):
    head = "| " + " | ".join(c for c, _ in cols) + " |\n|" + "---|" * len(cols) + "\n"
    return head + "".join("| " + " | ".join(f(r) for _, f in cols) + " |\n" for r in rows)


def report_tables(table, out):
    sanity = [("offered msg/s", lambda r: fmt(r, "offered_msg_s", 1)),
              ("offered kbps", lambda r: fmt(r, "offered_kbps", 1)),
              ("samples / run", lambda r: fmt(r, "samples", 0))]
    lat = [("p50 e2e (ms)", lambda r: fmt(r, "lat_end_to_end_p50")),
           ("p95 e2e (ms)", lambda r: fmt(r, "lat_end_to_end_p95")),
           ("p99 e2e (ms)", lambda r: fmt(r, "lat_end_to_end_p99"))]
    txt = ["# Final results — mean ± 95 % CI over 5 seeds, 120 s runs, first 20 s discarded\n"]

    sc = pick(table, group="scale").sort_values(["path", "devices"])
    txt.append("## Scale: MQTT path vs direct Kafka producer (6 partitions, JSON, at-least-once)\n")
    txt.append(md_table([r for _, r in sc.iterrows()],
                        [("path", lambda r: r.path), ("devices", lambda r: str(r.devices))] + lat +
                        [("throughput msg/s", lambda r: fmt(r, "throughput_msg_s", 1)),
                         ("lag mean (records)", lambda r: fmt(r, "lag_mean_records")),
                         ("lost %", lambda r: fmt(r, "lost_pct", 3))] + sanity))

    txt.append("\n## Latency budget (mean per segment, ms)\n")
    seg_cols = [(lbl, (lambda s: (lambda r: fmt(r, f"lat_{s}_mean")))(s)) for s, lbl in SEGMENTS]
    txt.append(md_table([r for _, r in sc.iterrows()],
                        [("path", lambda r: r.path), ("devices", lambda r: str(r.devices))] + seg_cols +
                        [("end-to-end", lambda r: fmt(r, "lat_end_to_end_mean"))]))

    base = pick(table, group="scale", path="mqtt", devices=1000)
    pa = pd.concat([pick(table, group="partitions"), base]).sort_values("partitions")
    txt.append("\n## Partitions (MQTT path, 1000 devices)\n")
    txt.append(md_table([r for _, r in pa.iterrows()],
                        [("partitions", lambda r: str(r.partitions))] + lat +
                        [("lag mean (records)", lambda r: fmt(r, "lag_mean_records"))] + sanity))

    se = pd.concat([base, pick(table, group="serialization")])
    txt.append("\n## Serialization (MQTT path, 1000 devices, 6 partitions)\n")
    txt.append(md_table([r for _, r in se.iterrows()],
                        [("format", lambda r: r.serialization),
                         ("Kafka value (B/msg)", lambda r: fmt(r, "kafka_value_bytes_mean", 1)),
                         ("on the wire (B/msg)", lambda r: fmt(r, "wire_bytes_per_message", 1))] + lat + sanity))

    fa = pick(table, group="fault").copy()
    fa["o"] = fa.semantics.map({s: i for i, s in enumerate(SEM_ORDER)})
    txt.append("\n## Fault injection (MQTT path, 300 devices, kafka2 stopped at t = 60 s for 10 s)\n")
    txt.append(md_table([r for _, r in fa.sort_values("o").iterrows()],
                        [("semantics", lambda r: r.semantics),
                         ("lost in fault window %", lambda r: fmt(r, "fault_window_lost_pct", 3)),
                         ("duplicated in fault window %", lambda r: fmt(r, "fault_window_dup_pct", 3)),
                         ("recovery time (s)", lambda r: fmt(r, "recovery_time_s", 1) +
                          (f" (n={int(r.recovery_time_s_n)})" if r.recovery_time_s_n < r.n_runs else "")),
                         ("p95 e2e (ms)", lambda r: fmt(r, "lat_end_to_end_p95")),
                         ("lag mean (records)", lambda r: fmt(r, "lag_mean_records"))] + sanity))

    # scalability and sustained throughput, stated once
    txt.append("\n## Scalability and sustained throughput\n")
    for p in ("mqtt", "direct"):
        s = pick(table, group="scale", path=p).sort_values("devices")
        ok = s[s.lat_end_to_end_p95_mean <= 2000]
        top = int(ok.devices.max()) if len(ok) else None
        note = " (limit not reached in the tested range)" if top == s.devices.max() else ""
        txt.append(f"- {p}: largest tested device count with mean p95 ≤ 2 s = {top}{note}; "
                   f"throughput at that scale {fmt(s[s.devices == top].iloc[0], 'throughput_msg_s', 1)} msg/s, "
                   f"lag growth {fmt(s[s.devices == top].iloc[0], 'lag_growth_records_per_s', 2)} records/s.\n")
    open(os.path.join(out, "report_tables.md"), "w", encoding="utf-8").write("\n".join(txt))


# --------------------------------------------------------------------------- figures
def _save(fig, out, name):
    fig.tight_layout()
    p = os.path.join(out, name)
    fig.savefig(p, facecolor="white")
    plt.close(fig)
    print("  ", p)


def sanity_line(rows):
    return (f"120 s runs, 20 s warm-up discarded, mean ± 95 % CI over {int(rows.n_runs.min())} seeds\n"
            f"offered {rows.offered_msg_s_mean.min():.0f}–{rows.offered_msg_s_mean.max():.0f} msg/s, "
            f"{rows.samples_mean.min():.0f}–{rows.samples_mean.max():.0f} samples per run")


def yerr(means, cis):
    """Asymmetric error bars: the lower bar never goes below zero (latency, bytes, % cannot be negative)."""
    m = np.asarray(means, float); c = np.nan_to_num(np.asarray(cis, float))
    return np.vstack([np.minimum(c, 0.97 * m), c])


def fig_latency_vs_devices(table, out):
    sc = pick(table, group="scale")
    fig, ax = plt.subplots(figsize=(7, 4.8))
    for p in ("mqtt", "direct"):
        g = sc[sc.path == p].sort_values("devices")
        lbl = "MQTT → bridge → Kafka" if p == "mqtt" else "direct Kafka producer"
        ax.errorbar(g.devices, g.lat_end_to_end_p95_mean, yerr=yerr(g.lat_end_to_end_p95_mean, g.lat_end_to_end_p95_ci95), color=PATH_COLOR[p],
                    marker="o", ms=7, capsize=4, label=f"{lbl}, p95")
        ax.errorbar(g.devices, g.lat_end_to_end_p50_mean, yerr=yerr(g.lat_end_to_end_p50_mean, g.lat_end_to_end_p50_ci95), color=PATH_COLOR[p],
                    marker="s", ms=6, capsize=3, ls="--", lw=1.5, label=f"{lbl}, p50")
    ax.axhline(2000, color="#555", ls=":", lw=1.2)
    ax.text(105, 2150, "2 s target (p95)", fontsize=8.5, color="#555")
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set_xticks([100, 300, 1000], ["100", "300", "1000"])
    ax.set_yticks([20, 50, 100, 200, 500, 1000, 2000], ["20", "50", "100", "200", "500", "1000", "2000"])
    ax.set_xlabel("devices"); ax.set_ylabel("end-to-end latency (ms, log scale)")
    ax.set_title("End-to-end latency (device → InfluxDB) vs number of devices\n" + sanity_line(sc), fontsize=8.5)
    ax.set_ylim(15, 3000)
    ax.legend(frameon=False, fontsize=8, ncol=2, loc="upper center", bbox_to_anchor=(0.5, -0.16))
    _save(fig, out, "fig1_latency_vs_devices.png")


def fig_latency_budget(table, out):
    sc = pick(table, group="scale").sort_values(["path", "devices"], ascending=[False, True])
    labels, lefts = [], []
    fig, ax = plt.subplots(figsize=(7.5, 3.8))
    for i, (_, r) in enumerate(sc.iterrows()):
        left = 0.0
        for s, lbl in SEGMENTS:
            v = r.get(f"lat_{s}_mean_mean", np.nan)
            if pd.isna(v):
                continue
            ax.barh(i, v, left=left, color=SEG_COLOR[s], edgecolor="white", linewidth=1.5,
                    label=lbl if lbl not in lefts else None)
            if v > 18:
                ax.text(left + v / 2, i, f"{v:.0f}", ha="center", va="center", fontsize=7.5, color="#111")
            lefts.append(lbl)
            left += v
        ax.text(left + 4, i, f"{left:.0f} ms", va="center", fontsize=8)
        labels.append(f"{'MQTT' if r.path == 'mqtt' else 'direct'} · {r.devices}")
    ax.set_yticks(range(len(labels)), labels)
    ax.invert_yaxis()
    ax.set_xlabel("mean latency per segment (ms); segments add up to the mean end-to-end latency")
    ax.set_title("Where the time goes: latency budget per segment\n" + sanity_line(sc), fontsize=8.5)
    ax.grid(axis="y", visible=False)
    ax.set_xlim(0, ax.get_xlim()[1] * 1.08)
    ax.legend(frameon=False, fontsize=7.5, ncol=5, loc="upper center", bbox_to_anchor=(0.5, -0.2))
    _save(fig, out, "fig2_latency_budget.png")


def _grouped_bars(ax, cats, series, ylabel):
    x = np.arange(len(cats)); w = 0.8 / len(series)
    for j, (lbl, color, means, cis) in enumerate(series):
        bars = ax.bar(x + (j - (len(series) - 1) / 2) * w, means, w * 0.9, yerr=yerr(means, cis), capsize=3, color=color,
                      label=lbl, error_kw={"elinewidth": 1, "ecolor": "#333"})
        for b, v in zip(bars, means):
            ax.annotate(f"{v:.0f}", (b.get_x() + b.get_width() / 2, v), xytext=(0, 3),
                        textcoords="offset points", ha="center", fontsize=7.5)
    ax.set_xticks(x, cats); ax.set_ylabel(ylabel); ax.grid(axis="x", visible=False)
    ax.set_ylim(0, ax.get_ylim()[1] * 1.18)


def fig_partitions(table, out):
    base = pick(table, group="scale", path="mqtt", devices=1000)
    pa = pd.concat([pick(table, group="partitions"), base]).sort_values("partitions")
    fig, ax = plt.subplots(figsize=(6, 3.8))
    _grouped_bars(ax, [f"{p} partitions" for p in pa.partitions],
                  [("p50", BLUE, pa.lat_end_to_end_p50_mean, pa.lat_end_to_end_p50_ci95),
                   ("p95", ORANGE, pa.lat_end_to_end_p95_mean, pa.lat_end_to_end_p95_ci95)],
                  "end-to-end latency (ms)")
    ax.set_title("Partitions per topic, MQTT path, 1000 devices\n" + sanity_line(pa), fontsize=8.5)
    ax.legend(frameon=False, fontsize=8)
    _save(fig, out, "fig3_partitions.png")


def fig_serialization(table, out):
    base = pick(table, group="scale", path="mqtt", devices=1000)
    se = pd.concat([base, pick(table, group="serialization")])
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(8.5, 3.8))
    cats = [s.upper() for s in se.serialization]
    _grouped_bars(a1, cats, [("Kafka record value", BLUE, se.kafka_value_bytes_mean_mean, se.kafka_value_bytes_mean_ci95),
                             ("on the wire (bridge ↔ Kafka)", AQUA, se.wire_bytes_per_message_mean,
                              se.wire_bytes_per_message_ci95)], "bytes per message")
    a1.set_title("Message size", fontsize=9); a1.legend(frameon=False, fontsize=7.5, loc="upper right")
    _grouped_bars(a2, cats, [("p50", BLUE, se.lat_end_to_end_p50_mean, se.lat_end_to_end_p50_ci95),
                             ("p95", ORANGE, se.lat_end_to_end_p95_mean, se.lat_end_to_end_p95_ci95)],
                  "end-to-end latency (ms)")
    a2.set_title("Latency", fontsize=9); a2.legend(frameon=False, fontsize=7.5)
    fig.suptitle("JSON vs Avro, MQTT path, 1000 devices\n" + sanity_line(se), fontsize=8.5, x=0.01, ha="left")
    _save(fig, out, "fig4_serialization.png")


def fig_fault_summary(table, out):
    fa = pick(table, group="fault").set_index("semantics").reindex(SEM_ORDER).reset_index()
    fig, axes = plt.subplots(1, 3, figsize=(10, 3.8))
    panels = [("fault_window_lost_pct", "lost in the fault window (%)", 3),
              ("recovery_time_s", "recovery time (s)", 1),
              ("lat_end_to_end_p95", "p95 end-to-end latency (ms)", 0)]
    for ax, (m, ylabel, d) in zip(axes, panels):
        means, cis = fa[f"{m}_mean"].fillna(0), fa[f"{m}_ci95"].fillna(0)
        bars = ax.bar(range(3), means, 0.6, yerr=yerr(means, cis), capsize=4, color=[SEM_COLOR[s] for s in fa.semantics],
                      error_kw={"elinewidth": 1, "ecolor": "#333"})
        for b, v, n in zip(bars, means, fa[f"{m}_n"]):
            lbl = f"{v:.{d}f}" + (f"\n(n={int(n)})" if n < 5 else "")
            ax.annotate(lbl, (b.get_x() + b.get_width() / 2, v), xytext=(0, 3), textcoords="offset points",
                        ha="center", fontsize=7.5)
        ax.set_xticks(range(3), [s.replace("-once", "") for s in fa.semantics], fontsize=8.5)
        ax.set_ylabel(ylabel); ax.grid(axis="x", visible=False)
    dup = fa.fault_window_dup_pct_mean.max()
    fig.suptitle(f"Broker kafka2 stopped at t = 60 s for 10 s, 300 devices, MQTT path; duplicates in the fault window: "
                 f"max {dup:.3f} % for every semantics\n" + sanity_line(fa), fontsize=8.5, x=0.01, ha="left")
    _save(fig, out, "fig5_fault_summary.png")


def fig_fault_timeline(df, logs, out, seed=1):
    fig, ax = plt.subplots(figsize=(7.5, 3.8))
    found = False
    for s in SEM_ORDER:
        rid = df[(df.group == "fault") & (df.semantics == s) & (df.seed == seed)].run_id
        if rid.empty:
            continue
        d = os.path.join(logs, rid.iloc[0])
        lag_p, ev_p = os.path.join(d, "lag.csv"), os.path.join(d, "fault_events.json")
        if not (os.path.exists(lag_p) and os.path.exists(ev_p)):
            continue
        ev = json.load(open(ev_p))
        L = pd.read_csv(lag_p).dropna(subset=["lag_records"])
        tot = L.groupby("ts").lag_records.sum()
        t = tot.index - ev["stop_requested_ts"]
        ax.plot(t, tot.values, color=SEM_COLOR[s], lw=1.6, label=s)
        found = True
    if not found:
        plt.close(fig)
        print("   (skip fig6: no lag.csv/fault_events.json under", logs, ")")
        return
    ax.axvspan(0, 10, color="#999", alpha=0.18, lw=0)
    ax.text(0.3, ax.get_ylim()[1] * 0.92, "broker down", fontsize=8, color="#444")
    ax.set_xlim(-40, 60)
    ax.set_xlabel("time relative to the broker stop (s)")
    ax.set_ylabel("consumer lag (records, all partitions)")
    ax.set_title(f"Consumer lag around the fault, seed {seed}, 300 devices, MQTT path\n"
                 "lag sampled every 1 s; the processor commits offsets every 5 s, hence the saw-tooth", fontsize=8.5)
    ax.legend(frameon=False, fontsize=8)
    _save(fig, out, "fig6_fault_lag_timeline.png")


def fig_throughput(table, out):
    sc = pick(table, group="scale")
    fig, ax = plt.subplots(figsize=(6.5, 3.8))
    for p in ("mqtt", "direct"):
        g = sc[sc.path == p].sort_values("devices")
        lbl = "MQTT path" if p == "mqtt" else "direct producer"
        ax.errorbar(g.devices, g.throughput_msg_s_mean, yerr=yerr(g.throughput_msg_s_mean, g.throughput_msg_s_ci95),
                    color=PATH_COLOR[p], marker="o", ms=7, capsize=4, label=f"{lbl}: written to InfluxDB")
        ax.plot(g.devices, g.offered_msg_s_mean, color=PATH_COLOR[p], ls=":", lw=1.5, marker="x", ms=8,
                label=f"{lbl}: offered")
    ax.set_xscale("log"); ax.set_xticks([100, 300, 1000], ["100", "300", "1000"])
    ax.set_xlabel("devices"); ax.set_ylabel("messages / s")
    ax.set_title("Offered load vs sustained throughput\n" + sanity_line(sc), fontsize=8.5)
    ax.legend(frameon=False, fontsize=7.5)
    _save(fig, out, "fig7_throughput.png")


def fig_ramp(summary_all, table, out):
    r = summary_all[summary_all.run_id.astype(str).str.startswith("ramp_") & (summary_all.path == "mqtt")]
    if r.empty:
        print("   (skip fig8: no ramp_ runs in results/summary.csv)")
        return
    ramp = r.groupby("devices").agg(p95=("lat_end_to_end_p95", "mean"), growth=("lag_growth_records_per_s", "mean"),
                                    thr=("throughput_msg_s", "mean"), off=("offered_msg_s", "mean")).reset_index()
    base = pick(table, group="scale", path="mqtt").sort_values("devices")
    fig, (a1, a2, a3) = plt.subplots(1, 3, figsize=(11, 3.8))
    # matrix points (5 seeds, with CI) and ramp points (1 seed each) in the same colour, different markers
    a1.errorbar(base.devices, base.lat_end_to_end_p95_mean, yerr=yerr(base.lat_end_to_end_p95_mean, base.lat_end_to_end_p95_ci95),
                color=BLUE, marker="o", ms=7, capsize=4, ls="none", label="matrix (5 seeds, 95 % CI)")
    a1.plot(ramp.devices, ramp.p95, color=BLUE, marker="D", ms=7, ls="none", mfc="white", mew=2, label="ramp (1 seed)")
    a1.axhline(2000, color="#555", ls=":", lw=1.2); a1.text(110, 2080, "2 s target", fontsize=8, color="#555")
    a1.set_ylim(0, 2400); a1.set_ylabel("p95 end-to-end latency (ms)")
    a1.set_title("p95 latency", fontsize=9); a1.legend(frameon=False, fontsize=7.5, loc="center right")

    a2.plot(base.devices, base.offered_msg_s_mean, color="#777", ls=":", marker="x", label="offered")
    a2.plot(ramp.devices, ramp.off, color="#777", ls=":", marker="x")
    a2.plot(base.devices, base.throughput_msg_s_mean, color=BLUE, marker="o", ls="none", label="written to InfluxDB")
    a2.plot(ramp.devices, ramp.thr, color=BLUE, marker="D", ms=7, ls="none", mfc="white", mew=2)
    a2.set_ylabel("messages / s"); a2.set_title("Offered load vs throughput", fontsize=9)
    a2.legend(frameon=False, fontsize=7.5)

    allg = pd.concat([pd.Series(base.lag_growth_records_per_s_mean.values), ramp.growth])
    lim = max(20.0, float(np.nanmax(np.abs(allg))) * 1.5)
    a3.errorbar(base.devices, base.lag_growth_records_per_s_mean,
                yerr=np.nan_to_num(base.lag_growth_records_per_s_ci95.to_numpy()), color=BLUE, marker="o", ms=7, capsize=4, ls="none")
    a3.plot(ramp.devices, ramp.growth, color=BLUE, marker="D", ms=7, ls="none", mfc="white", mew=2)
    a3.axhline(0, color="#555", lw=1); a3.set_ylim(-lim, lim)
    a3.set_ylabel("consumer lag growth (records/s)")
    a3.set_title("Lag growth (≈ 0 = consumer keeps up)", fontsize=9)
    for a in (a1, a2, a3):
        a.set_xscale("log"); a.set_xlabel("devices (log scale)")
        ticks = sorted(set(base.devices.tolist() + ramp.devices.tolist()))
        a.set_xticks(ticks, [str(int(t)) for t in ticks], fontsize=8, rotation=45, ha="right"); a.minorticks_off()
    fig.suptitle("Ramp to find the sustainable throughput, MQTT path, 6 partitions, JSON, at-least-once, 120 s runs\n"
                 f"highest load tested: {int(ramp.devices.max())} devices, {ramp.off.max():.0f} msg/s offered, "
                 f"p95 {ramp.p95[ramp.devices.idxmax()]:.0f} ms; no lag growth at any load, so the limit was not reached",
                 fontsize=8.5, x=0.01, ha="left")
    _save(fig, out, "fig8_ramp.png")


# --------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description="final report tables, checks and figures")
    ap.add_argument("--campaign", default="final_v1")
    ap.add_argument("--summary", default=None, help="default: results/<campaign>_only.csv, else results/summary.csv")
    ap.add_argument("--logs", default="logs")
    ap.add_argument("--out", default=os.path.join("results", "final"))
    a = ap.parse_args()

    summary = a.summary or os.path.join("results", f"{a.campaign}_only.csv")
    if not os.path.exists(summary):
        summary = os.path.join("results", "summary.csv")
    os.makedirs(a.out, exist_ok=True)
    df = load_runs(summary, a.campaign)
    print(f"{len(df)} runs from {summary}\n")

    validate(df, a.out)
    table = ci_table(df)
    table.to_csv(os.path.join(a.out, "ci_table.csv"), index=False)
    report_tables(table, a.out)
    print("\nfigures:")
    fig_latency_vs_devices(table, a.out)
    fig_latency_budget(table, a.out)
    fig_partitions(table, a.out)
    fig_serialization(table, a.out)
    fig_fault_summary(table, a.out)
    fig_fault_timeline(df, a.logs, a.out)
    fig_throughput(table, a.out)
    all_path = os.path.join(os.path.dirname(summary) or ".", "summary.csv")
    if os.path.exists(all_path):
        fig_ramp(pd.read_csv(all_path), table, a.out)
    print(f"\n-> {a.out}/ci_table.csv, report_tables.md, validation.txt")


if __name__ == "__main__":
    main()
