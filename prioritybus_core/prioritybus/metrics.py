"""Turn a SimResult into per-topic and overall metrics."""
import numpy as np


def topic_metrics(res):
    k = len(res.topics)
    lat = [[] for _ in range(k)]
    done_times = [[] for _ in range(k)]
    for m in res.delivered:
        lat[m.topic].append(m.t_done - m.t_pub)
        done_times[m.topic].append(m.t_done)
    drops = [0] * k
    for m in res.dropped:
        drops[m.topic] += 1

    rows = []
    for ti, spec in enumerate(res.topics):
        pub = res.published_per_topic[ti]
        L = np.array(lat[ti]) if lat[ti] else np.array([np.nan])
        late = int(np.sum(L > spec.deadline_s)) if lat[ti] else 0
        # Starvation metric: longest stretch with no delivery on this topic,
        # including the stretches at the start and end of the run.
        ts = np.array(sorted(done_times[ti]))
        edges = np.concatenate(([0.0], ts, [res.horizon_s]))
        max_gap = float(np.max(np.diff(edges))) if len(edges) > 1 else res.horizon_s
        rows.append({
            "topic": spec.name,
            "published": pub,
            "delivered": len(lat[ti]),
            "dropped": drops[ti],
            "drop_rate": drops[ti] / pub if pub else 0.0,
            "lat_p50_ms": float(np.nanpercentile(L, 50) * 1e3),
            "lat_p99_ms": float(np.nanpercentile(L, 99) * 1e3),
            "lat_max_ms": float(np.nanmax(L) * 1e3),
            # a message misses its deadline if it is dropped or arrives late
            "deadline_miss_rate": (drops[ti] + late) / pub if pub else 0.0,
            "max_gap_ms": max_gap * 1e3,
        })
    return rows


def overall_metrics(res):
    delivered_bytes = sum(m.size for m in res.delivered)
    return {
        "policy": res.policy,
        "link_MBps": res.link_Bps / 1e6,
        "goodput_MBps": delivered_bytes / res.end_time_s / 1e6,
        "link_util": res.bytes_sent / (res.link_Bps * res.end_time_s),
        "wasted_MB": res.wasted_bytes / 1e6,
        "peak_buffer_MB": res.peak_buffered_bytes / 1e6,
        "decisions": res.decisions,
        "sched_us_per_decision": 1e6 * res.sched_wall_s / max(res.decisions, 1),
        **res.sched_stats,
    }
