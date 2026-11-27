"""
Workload generation: turns a scenario JSON into a time-ordered list of
published messages.

Each topic is a jittered periodic source:
    t_{k+1} = t_k + period(t_k) * (1 + N(0, jitter))
    size    = nominal_size * size_mult(t) * (1 + N(0, size_noise))
with optional burst windows that multiply rate and/or message size.

`load_euroc()` replaces the synthetic IMU and camera timestamps with the
real ones from a EuRoC MAV sequence (ETH Zurich, open dataset), so real
sensor timing irregularities are preserved.
"""
import csv
import json
import os

import numpy as np

from .model import Message, TopicSpec


def load_scenario(path):
    with open(path) as f:
        sc = json.load(f)
    sc["topic_specs"] = [TopicSpec(**t) for t in sc["topics"]]
    return sc


def nominal_load_Bps(specs):
    return sum(t.nominal_Bps for t in specs)


def _burst_for(bursts, name, t):
    rate_mult = size_mult = 1.0
    for b in bursts:
        if b["topic"] == name and b["t_start"] <= t < b["t_end"]:
            rate_mult *= b.get("rate_mult", 1.0)
            size_mult *= b.get("size_mult", 1.0)
    return rate_mult, size_mult


def generate_topic(ti, spec, duration, bursts, rng, timestamps=None):
    msgs = []
    if timestamps is None:
        t = rng.uniform(0, 1.0 / spec.rate_hz)      # random phase
        timestamps = []
        while t < duration:
            timestamps.append(t)
            rate_mult, _ = _burst_for(bursts, spec.name, t)
            period = 1.0 / (spec.rate_hz * rate_mult)
            t += max(period * (1 + rng.normal(0, spec.jitter)), period * 0.2)
    for seq, t in enumerate(timestamps):
        _, size_mult = _burst_for(bursts, spec.name, t)
        size = spec.size_bytes * size_mult * (1 + rng.normal(0, spec.size_noise))
        msgs.append(Message(ti, seq, float(t), max(1, int(size))))
    return msgs


def generate(scenario, seed=None, real_timestamps=None):
    """real_timestamps: optional {topic_name: [t0, t1, ...]} overrides."""
    rng = np.random.default_rng(scenario["seed"] if seed is None else seed)
    specs = scenario["topic_specs"]
    dur = scenario["duration_s"]
    bursts = scenario.get("bursts", [])
    real_timestamps = real_timestamps or {}
    allm = []
    for ti, spec in enumerate(specs):
        allm += generate_topic(ti, spec, dur, bursts, rng,
                               real_timestamps.get(spec.name))
    allm.sort(key=lambda m: (m.t_pub, m.topic))
    return allm


# ---------------------------------------------------------------------------
def _read_euroc_csv(path, duration):
    """EuRoC format: first column '#timestamp [ns]'. Returns seconds from 0."""
    ts = []
    with open(path) as f:
        for row in csv.reader(f):
            if not row or row[0].startswith("#"):
                continue
            ts.append(int(row[0]))
    ts = np.array(sorted(ts), dtype=np.int64)
    sec = (ts - ts[0]) / 1e9
    return sec[sec < duration].tolist()


def load_euroc(mav0_dir, scenario, imu_topic="/imu/data",
               cam_topic="/camera/image_raw"):
    """Real IMU (200 Hz) and cam0 (20 Hz) timestamps from a EuRoC sequence.

    mav0_dir: path to the extracted '<sequence>/mav0' folder, containing
              imu0/data.csv and cam0/data.csv
    """
    dur = scenario["duration_s"]
    out = {}
    imu_csv = os.path.join(mav0_dir, "imu0", "data.csv")
    cam_csv = os.path.join(mav0_dir, "cam0", "data.csv")
    if os.path.exists(imu_csv):
        out[imu_topic] = _read_euroc_csv(imu_csv, dur)
    if os.path.exists(cam_csv):
        out[cam_topic] = _read_euroc_csv(cam_csv, dur)
    if not out:
        raise FileNotFoundError(f"no imu0/cam0 data.csv under {mav0_dir}")
    return out
