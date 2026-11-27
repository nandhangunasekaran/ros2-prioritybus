"""
Real-time broker: the same schedulers as the simulator, driven by a real clock.

    sensor callbacks                                     link thread
    ---------------- submit() --> [ scheduler ] --> next_message() -> sleep(frag / link) -> deliver()
                                  ring buffers + heap
                                  (one lock protects it)

The simulator *calculates* when each fragment would finish. Here a background
thread really waits that long, so the link really is slower than the sensors.
The scheduling decisions are made by exactly the same code.
"""
import threading
import time
from collections import deque

from .model import Message
from .schedulers import make_scheduler


class LiveMessage(Message):
    """A Message that also carries its real payload (e.g. serialized ROS bytes)."""
    __slots__ = ("payload",)

    def __init__(self, topic, seq, t_pub, size, payload):
        super().__init__(topic, seq, t_pub, size)
        self.payload = payload


class _TopicStats:
    """Running numbers for one topic."""
    __slots__ = ("published", "delivered", "dropped", "queued",
                 "latencies", "max_gap", "waiting_since")

    def __init__(self, window):
        self.published = 0
        self.delivered = 0
        self.dropped = 0
        self.queued = 0                       # messages held (buffer + tx slot)
        self.latencies = deque(maxlen=window)  # last N latencies [s]
        self.max_gap = 0.0                    # longest wait without service [s]
        self.waiting_since = None             # None = nothing queued


class RealTimeBroker:
    def __init__(self, topics, policy="aging", link_Bps=20e6, frag_bytes=65536,
                 deliver=None, window=2000, **sched_kw):
        self.topics = topics
        self.sched = make_scheduler(policy, topics, **sched_kw)
        self.link_Bps = float(link_Bps)
        self.frag_bytes = int(frag_bytes)
        self.deliver = deliver or (lambda msg: None)

        self.lock = threading.Lock()
        self.wake = threading.Condition(self.lock)
        self.stats = [_TopicStats(window) for _ in topics]
        self.seq = [0] * len(topics)
        self.bytes_sent = 0
        self.wasted_bytes = 0
        self.busy_s = 0.0

        self.t0 = time.monotonic()
        self._running = False
        self._thread = None

    def now(self):
        """Seconds since the broker was created."""
        return time.monotonic() - self.t0

    # ---- producer side (called from sensor callbacks) ----------------------
    def submit(self, ti, payload, size=None):
        """Queue one message for topic index `ti`. Returns False if this
        caused an older message to be evicted (dropped)."""
        size = len(payload) if size is None else int(size)
        with self.lock:
            now = self.now()
            msg = LiveMessage(ti, self.seq[ti], now, size, payload)
            self.seq[ti] += 1

            st = self.stats[ti]
            st.published += 1
            if st.queued == 0:
                st.waiting_since = now        # topic just became backlogged
            st.queued += 1

            evicted = self.sched.enqueue(msg, now)
            if evicted is not None:
                evicted.dropped = True
                es = self.stats[evicted.topic]
                es.dropped += 1
                es.queued -= 1
                if es.queued == 0:
                    es.waiting_since = None
                self.wasted_bytes += evicted.size - evicted.remaining

            self.wake.notify()                # link thread may be sleeping
        return evicted is None

    # ---- consumer side (the emulated link) ---------------------------------
    def _link_loop(self):
        next_free = time.monotonic()
        while True:
            # 1) ask the scheduler which message goes next
            with self.lock:
                idle = False
                msg = None
                while self._running:
                    msg = self.sched.next_message(self.now())
                    if msg is not None:
                        break
                    idle = True
                    self.wake.wait(0.1)
                if not self._running:
                    return
                frag = min(msg.remaining, self.frag_bytes)
                if msg.t_first_tx is None:
                    msg.t_first_tx = self.now()

            # 2) "transmit": wait frag / link_Bps seconds, outside the lock so
            #    sensors can keep submitting. Sleeping until an absolute time
            #    stops small oversleeps from adding up and slowing the link.
            dur = frag / self.link_Bps
            t = time.monotonic()
            if idle or t - next_free > 0.05:
                next_free = t
            next_free += dur
            delay = next_free - time.monotonic()
            if delay > 0:
                time.sleep(delay)

            # 3) book-keeping
            done = None
            with self.lock:
                self.bytes_sent += frag
                self.busy_s += dur
                if msg.dropped:               # evicted mid-send (only if
                    self.wasted_bytes += frag  # protect_inflight=False)
                    continue
                msg.remaining -= frag
                if msg.remaining == 0:
                    now = self.now()
                    msg.t_done = now
                    self.sched.on_complete(msg, now)
                    st = self.stats[msg.topic]
                    st.delivered += 1
                    st.queued -= 1
                    st.latencies.append(now - msg.t_pub)
                    st.max_gap = max(st.max_gap, now - st.waiting_since)
                    st.waiting_since = now if st.queued > 0 else None
                    done = msg

            # 4) hand the finished message on (outside the lock)
            if done is not None:
                self.deliver(done)

    def start(self):
        self._running = True
        self._thread = threading.Thread(target=self._link_loop,
                                        name="prioritybus-link", daemon=True)
        self._thread.start()

    def stop(self):
        with self.lock:
            self._running = False
            self.wake.notify_all()
        if self._thread is not None:
            self._thread.join(timeout=1.0)

    # ---- numbers for the monitor --------------------------------------------
    def snapshot(self):
        with self.lock:
            now = self.now()
            out = {
                "t": round(now, 3),
                "policy": self.sched.name,
                "link_MBps": self.link_Bps / 1e6,
                "utilisation": self.busy_s / now if now > 0 else 0.0,
                "sent_MB": self.bytes_sent / 1e6,
                "wasted_MB": self.wasted_bytes / 1e6,
                "buffered_MB": self.sched.buffered_bytes / 1e6,
                "topics": [],
            }
            for spec, st in zip(self.topics, self.stats):
                lat = sorted(st.latencies)
                gap = st.max_gap
                if st.waiting_since is not None:  # include the wait in progress
                    gap = max(gap, now - st.waiting_since)
                row = {
                    "name": spec.name,
                    "priority": spec.priority,
                    "published": st.published,
                    "delivered": st.delivered,
                    "dropped": st.dropped,
                    "queued": st.queued,
                    "deadline_ms": spec.deadline_s * 1e3,
                    "max_gap_ms": gap * 1e3,
                }
                if lat:
                    row["lat_mean_ms"] = 1e3 * sum(lat) / len(lat)
                    row["lat_p99_ms"] = 1e3 * lat[int(0.99 * (len(lat) - 1))]
                    row["lat_max_ms"] = 1e3 * lat[-1]
                    late = sum(1 for x in lat if x > spec.deadline_s)
                    row["deadline_miss"] = late / len(lat)
                out["topics"].append(row)
        return out
