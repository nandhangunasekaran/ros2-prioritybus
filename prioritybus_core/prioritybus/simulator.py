"""
Discrete-event simulation of a broker forwarding sensor messages over a
bandwidth-limited link.

Events:  (a) a sensor publishes a message   -> scheduler.enqueue()
         (b) the link finishes a fragment   -> maybe scheduler.on_complete()

Large messages are split into fragments (DDS/RTPS does the same, ~64 KB over
UDP). The scheduler is consulted before every fragment, so a 5 ms IMU sample
never has to wait behind a whole 900 KB camera frame -- only behind the
fragment currently on the wire. The link is non-preemptive per fragment.
"""
import time
from dataclasses import dataclass, field

from .model import Message


@dataclass
class SimResult:
    policy: str
    topics: list
    link_Bps: float
    horizon_s: float
    delivered: list = field(default_factory=list)   # completed Message objs
    dropped: list = field(default_factory=list)     # evicted Message objs
    published_per_topic: list = field(default_factory=list)
    bytes_sent: int = 0
    wasted_bytes: int = 0        # fragments sent for msgs later evicted
    peak_buffered_bytes: int = 0
    decisions: int = 0
    sched_wall_s: float = 0.0    # wall time spent inside the scheduler
    sched_stats: dict = field(default_factory=dict)
    end_time_s: float = 0.0      # when the last fragment finished (drain)


def clone_arrivals(arrivals):
    """Fresh Message objects so the same workload can be replayed per policy."""
    return [Message(m.topic, m.seq, m.t_pub, m.size) for m in arrivals]


def simulate(topics, arrivals, scheduler, link_Bps, frag_bytes=65536,
             horizon_s=None):
    arrivals = clone_arrivals(arrivals)
    n = len(arrivals)
    if horizon_s is None:
        horizon_s = arrivals[-1].t_pub if arrivals else 0.0

    res = SimResult(scheduler.name, topics, link_Bps, horizon_s)
    res.published_per_topic = [0] * len(topics)
    for m in arrivals:
        res.published_per_topic[m.topic] += 1

    INF = float("inf")
    i = 0
    t = 0.0
    inflight = None      # (msg, frag_bytes)
    inflight_end = INF
    perf = time.perf_counter

    while True:
        next_arr = arrivals[i].t_pub if i < n else INF

        if inflight is None:
            # Link idle: ask the scheduler for work.
            t0 = perf()
            msg = scheduler.next_message(t)
            res.sched_wall_s += perf() - t0
            if msg is not None:
                res.decisions += 1
                frag = msg.remaining if msg.remaining < frag_bytes else frag_bytes
                if msg.t_first_tx is None:
                    msg.t_first_tx = t
                inflight = (msg, frag)
                inflight_end = t + frag / link_Bps
                continue
            if i >= n:
                break                      # nothing queued, nothing coming
            t = next_arr                   # idle until next publish

        if next_arr <= inflight_end:
            # (a) publish event
            t = next_arr
            m = arrivals[i]
            i += 1
            t0 = perf()
            evicted = scheduler.enqueue(m, t)
            res.sched_wall_s += perf() - t0
            if evicted is not None:
                evicted.dropped = True
                res.dropped.append(evicted)
                # fragments of it that already crossed the link were wasted
                res.wasted_bytes += evicted.size - evicted.remaining
        else:
            # (b) fragment finished
            t = inflight_end
            msg, frag = inflight
            inflight, inflight_end = None, INF
            res.bytes_sent += frag
            if msg.dropped:                # evicted while on the wire
                res.wasted_bytes += frag
                continue
            msg.remaining -= frag
            if msg.remaining == 0:
                msg.t_done = t
                t0 = perf()
                scheduler.on_complete(msg, t)
                res.sched_wall_s += perf() - t0
                res.delivered.append(msg)

    res.end_time_s = max(t, horizon_s)
    res.peak_buffered_bytes = scheduler.peak_buffered_bytes
    for attr in ("heap_pushes", "stale_pops", "rebuilds"):
        if hasattr(scheduler, attr):
            res.sched_stats[attr] = getattr(scheduler, attr)
    return res
