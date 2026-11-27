"""
Live demo: run the simulation and compare the four scheduling rules.

    python demo.py                     # link 1.5x too slow, alpha = 10
    python demo.py --load 2.0          # heavier overload
    python demo.py --alpha 100         # too much aging: the IMU suffers
    python demo.py --no-plot           # table only, no graph window

Prints a table (averaged over 5 runs, the same numbers as the report) and
then opens the timeline graph: every IMU and camera message of one run.
"""
import argparse
import os
import statistics as st
import sys
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)

from prioritybus import (load_scenario, generate, nominal_load_Bps, simulate,
                         make_scheduler, topic_metrics)

RULES = [("fifo", "FIFO"), ("strict", "Strict priority"),
         ("edf", "EDF"), ("aging", "Priority + aging (ours)")]
IMU, CAM = "/imu/data", "/camera/image_raw"


def run_rule(sc, arrivals, rule, load, alpha):
    specs = sc["topic_specs"]
    kw = {"alpha": alpha} if rule == "aging" else {}
    sched = make_scheduler(rule, specs, **kw)
    return simulate(specs, arrivals, sched, nominal_load_Bps(specs) / load,
                    sc["fragment_bytes"], sc["duration_s"])


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--load", type=float, default=1.5,
                    help="offered load / link capacity (1.5 = link 1.5x too slow)")
    ap.add_argument("--alpha", type=float, default=10.0,
                    help="aging rate for our rule, priority points per second")
    ap.add_argument("--seeds", type=int, default=5, help="number of runs to average")
    ap.add_argument("--no-plot", action="store_true", help="skip the graph window")
    args = ap.parse_args()
    if args.load <= 0 or args.seeds < 1:
        ap.error("--load must be > 0 and --seeds >= 1")

    sc = load_scenario(os.path.join(ROOT, "scenarios", "warehouse_amr.json"))
    specs = sc["topic_specs"]
    nominal = nominal_load_Bps(specs) / 1e6
    print()
    print("PriorityBus demo")
    print(f"  Sensors produce {nominal:.2f} MB/s, link carries {nominal / args.load:.2f} MB/s"
          f"  (load = {args.load:g})")
    print(f"  Aging rate alpha = {args.alpha:g}   |   averaged over {args.seeds} runs"
          f" of {sc['duration_s']:g} s each")
    print()

    t0 = time.perf_counter()
    workloads = [generate(sc, seed=s) for s in range(1, args.seeds + 1)]
    rows = []
    for rule, name in RULES:
        per = {"imu_p99": [], "imu_miss": [], "cam_gap": [], "cam_drop": []}
        for arr in workloads:
            tm = {r["topic"]: r for r in topic_metrics(run_rule(sc, arr, rule, args.load, args.alpha))}
            per["imu_p99"].append(tm[IMU]["lat_p99_ms"])
            per["imu_miss"].append(100 * tm[IMU]["deadline_miss_rate"])
            per["cam_gap"].append(tm[CAM]["max_gap_ms"])
            per["cam_drop"].append(100 * tm[CAM]["drop_rate"])
        rows.append((name, {k: st.mean(v) for k, v in per.items()}))
    elapsed = time.perf_counter() - t0

    hdr = f"  {'Rule':<25}{'IMU p99':>12}{'IMU late':>10}{'Camera longest gap':>20}{'Camera dropped':>16}   Verdict"
    print(hdr)
    print("  " + "-" * (len(hdr) - 2))
    for name, m in rows:
        imu_ok = m["imu_miss"] < 1.0
        cam_ok = m["cam_gap"] <= 500
        verdict = ("OK" if imu_ok and cam_ok else
                   ", ".join(x for x, bad in (("IMU late", not imu_ok),
                                              ("camera starved", not cam_ok)) if bad))
        print(f"  {name:<25}{m['imu_p99']:>9.2f} ms{m['imu_miss']:>8.1f} %"
              f"{m['cam_gap']:>17,.0f} ms{m['cam_drop']:>14.1f} %   {verdict}")
    print()
    print("  IMU deadline = 5 ms. Camera counts as starved if it goes over 500 ms without a delivery.")
    print(f"  Simulated {len(RULES) * args.seeds} runs "
          f"({sum(len(w) for w in workloads) * len(RULES):,} messages) in {elapsed:.1f} s.")
    print()

    if not args.no_plot:
        plot_timeline(sc, args.load, args.alpha)


def plot_timeline(sc, load, alpha):
    try:
        import matplotlib.pyplot as plt
    except ImportError:
        print("  (matplotlib not installed: pip install matplotlib to see the graph)")
        return
    arr = generate(sc)                     # one run, scenario seed
    burst = sc["bursts"][0]
    fig, axes = plt.subplots(4, 1, figsize=(10, 8), sharex=True, sharey=True)
    order = [RULES[3], RULES[1], RULES[2], RULES[0]]   # same order as slide 10
    for ax, (rule, name) in zip(axes, order):
        r = run_rule(sc, arr, rule, load, alpha)
        ax.axvspan(burst["t_start"], burst["t_end"], color="#e6e6e6", lw=0)
        for ti, lbl, col, mk, s in ((0, "IMU", "#1f77b4", ".", 3), (3, "Camera", "#ff7f0e", "s", 8)):
            ms = [m for m in r.delivered if m.topic == ti]
            ax.scatter([m.t_pub for m in ms], [(m.t_done - m.t_pub) * 1e3 for m in ms],
                       s=s, color=col, marker=mk, lw=0, label=lbl)
        gap = {row["topic"]: row["max_gap_ms"] for row in topic_metrics(r)}[CAM]
        ax.set_yscale("log"); ax.set_ylim(0.3, 1500)
        ax.set_title(f"{name}   (longest camera gap = {gap:,.0f} ms)", loc="left", fontsize=11)
        ax.set_ylabel("Latency (ms)")
        ax.grid(True, ls=":", lw=0.6)
    axes[0].legend(loc="upper right", markerscale=2)
    axes[-1].set_xlabel("Publish time (s)   |   grey band = LiDAR burst")
    fig.suptitle(f"Every IMU and camera message, load = {load:g}, alpha = {alpha:g}", fontsize=12)
    fig.tight_layout()
    print("  Opening the timeline graph (close the window to finish)...")
    plt.show()


if __name__ == "__main__":
    main()
