"""
Replay the warehouse scenario through the REAL-TIME broker (no ROS needed).

    python3 -m prioritybus.replay --policy strict
    python3 -m prioritybus.replay --policy aging --load 1.5 --seconds 10

Messages are submitted at their scenario timestamps using the wall clock,
and the link thread really sleeps for each fragment. At the end it prints
the same per-topic table the ROS monitor will show.
"""
import argparse
import os
import time

from .broker import RealTimeBroker
from .workload import generate, load_scenario, nominal_load_Bps


def default_scenario():
    """Find warehouse_amr.json: next to the source code, else in the ROS share dir."""
    here = os.path.dirname(os.path.realpath(__file__))
    path = os.path.join(here, "..", "scenarios", "warehouse_amr.json")
    if os.path.exists(path):
        return path
    try:
        from ament_index_python.packages import get_package_share_directory
        share = get_package_share_directory("prioritybus_core")
        return os.path.join(share, "scenarios", "warehouse_amr.json")
    except Exception:
        return path


def print_table(snap):
    print(f"\npolicy: {snap['policy']}   link: {snap['link_MBps']:.1f} MB/s   "
          f"utilisation: {100 * snap['utilisation']:.0f}%")
    print(f"{'topic':<20}{'prio':>5}{'pub':>7}{'deliv':>7}{'drop':>6}"
          f"{'p99 ms':>9}{'max gap ms':>12}")
    for r in snap["topics"]:
        p99 = f"{r['lat_p99_ms']:.1f}" if "lat_p99_ms" in r else "-"
        print(f"{r['name']:<20}{r['priority']:>5}{r['published']:>7}"
              f"{r['delivered']:>7}{r['dropped']:>6}{p99:>9}"
              f"{r['max_gap_ms']:>12.0f}")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--policy", default="aging", choices=["fifo", "strict", "edf", "aging"])
    ap.add_argument("--load", type=float, default=1.5, help="offered load / link speed")
    ap.add_argument("--alpha", type=float, default=10.0)
    ap.add_argument("--seconds", type=float, default=10.0)
    ap.add_argument("--scenario", default=default_scenario())
    a = ap.parse_args()

    sc = load_scenario(a.scenario)
    sc["duration_s"] = a.seconds
    specs = sc["topic_specs"]
    arrivals = generate(sc)
    link = nominal_load_Bps(specs) / a.load
    kw = {"alpha": a.alpha} if a.policy == "aging" else {}

    broker = RealTimeBroker(specs, policy=a.policy, link_Bps=link,
                            frag_bytes=sc["fragment_bytes"], **kw)
    broker.start()
    print(f"replaying {len(arrivals)} messages over {a.seconds:.0f} s ...")
    t0 = time.monotonic()
    for m in arrivals:
        delay = t0 + m.t_pub - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        broker.submit(m.topic, b"", size=m.size)   # size only, no real bytes
    snap = broker.snapshot()
    broker.stop()
    print_table(snap)


if __name__ == "__main__":
    main()
