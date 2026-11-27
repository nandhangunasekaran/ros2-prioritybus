"""Tests for the real-time broker. These run in real time (~5 s total)."""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from prioritybus import RealTimeBroker, TopicSpec


def spec(name, prio, depth=50, deadline=0.1):
    return TopicSpec(name, rate_hz=1, size_bytes=1, priority=prio,
                     depth=depth, deadline_s=deadline)


def wait_until(cond, timeout=3.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.01)
    return False


def test_delivers_everything_in_order():
    got = []
    b = RealTimeBroker([spec("/a", 2), spec("/b", 1)], policy="aging",
                       link_Bps=50e6, deliver=got.append)
    b.start()
    for i in range(20):
        b.submit(0, bytes(100))
        b.submit(1, bytes(100))
    assert wait_until(lambda: len(got) == 40)
    b.stop()
    for ti in (0, 1):
        seqs = [m.seq for m in got if m.topic == ti]
        assert seqs == list(range(20))       # per-topic order kept
    assert all(m.payload == bytes(100) for m in got)


def test_link_speed_is_respected():
    # 2 MB through a 10 MB/s link must take ~0.2 s, not less.
    got = []
    b = RealTimeBroker([spec("/a", 1, depth=100)], link_Bps=10e6,
                       deliver=got.append)
    for _ in range(20):
        b.submit(0, b"", size=100_000)
    t0 = time.monotonic()
    b.start()
    assert wait_until(lambda: len(got) == 20)
    elapsed = time.monotonic() - t0
    b.stop()
    assert 0.18 < elapsed < 0.30, elapsed


def test_ring_buffer_drops_oldest():
    b = RealTimeBroker([spec("/a", 1, depth=3)], link_Bps=1e6)
    results = [b.submit(0, bytes(10)) for _ in range(5)]   # not started
    assert results == [True, True, True, False, False]
    snap = b.snapshot()["topics"][0]
    assert snap["dropped"] == 2 and snap["queued"] == 3


def _overload(policy, seconds=1.5, **kw):
    """High-priority topic alone needs more than the link can carry."""
    topics = [spec("/high", 10, depth=5), spec("/low", 1, depth=5)]
    b = RealTimeBroker(topics, policy=policy, link_Bps=2e6, **kw)
    b.start()
    for i in range(int(seconds * 100)):
        b.submit(0, b"", size=30_000)      # 100 Hz x 30 KB = 3 MB/s > 2 MB/s
        if i % 10 == 0:
            b.submit(1, b"", size=5_000)   # 10 Hz
        time.sleep(0.01)
    snap = b.snapshot()
    b.stop()
    return {r["name"]: r for r in snap["topics"]}


def test_strict_starves_low_priority():
    r = _overload("strict")
    assert r["/low"]["delivered"] == 0
    assert r["/low"]["max_gap_ms"] > 1000


def test_aging_serves_low_priority():
    r = _overload("aging", alpha=100.0)    # overtakes after (10-1)/100 = 90 ms
    assert r["/low"]["delivered"] >= 5
    assert r["/low"]["max_gap_ms"] < 400
