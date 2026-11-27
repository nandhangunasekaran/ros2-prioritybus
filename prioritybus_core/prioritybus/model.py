"""Plain data types shared by the simulator: topic specs and messages."""
from dataclasses import dataclass


@dataclass(frozen=True)
class TopicSpec:
    name: str            # ROS 2 topic name, e.g. "/imu/data"
    rate_hz: float       # nominal publish rate
    size_bytes: int      # nominal serialized message size
    priority: int        # static priority, higher = more important
    depth: int           # QoS KEEP_LAST depth = ring buffer capacity
    deadline_s: float    # freshness requirement for the consumer
    jitter: float = 0.02  # std-dev of period jitter, as a fraction of period
    size_noise: float = 0.0  # std-dev of size variation, as a fraction

    @property
    def nominal_Bps(self):
        return self.rate_hz * self.size_bytes


class Message:
    """One published sample. Uses __slots__ to keep per-message memory small."""
    __slots__ = ("topic", "seq", "t_pub", "size", "remaining",
                 "t_first_tx", "t_done", "dropped")

    def __init__(self, topic, seq, t_pub, size):
        self.topic = topic        # topic index (int)
        self.seq = seq
        self.t_pub = t_pub        # publish timestamp [s]
        self.size = size          # bytes
        self.remaining = size     # bytes still to transmit
        self.t_first_tx = None    # when its first fragment hit the link
        self.t_done = None        # when its last fragment finished
        self.dropped = False      # evicted from a full ring buffer

    def __repr__(self):
        return f"Msg(t{self.topic}#{self.seq} @{self.t_pub:.4f}s {self.size}B)"
