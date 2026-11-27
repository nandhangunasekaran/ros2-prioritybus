"""Correctness tests. Run with:  python -m pytest -q   (or python tests/test_core.py)"""
import heapq
import os
import random
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from prioritybus import (BinaryHeap, RingBuffer, TopicSpec, Message, simulate,
                         make_scheduler, POLICIES, load_scenario, generate,
                         nominal_load_Bps, load_euroc)

HERE = os.path.dirname(__file__)


# ---------------- RingBuffer ------------------------------------------------
def test_ring_fifo_order_and_wrap():
    rb = RingBuffer(3)
    for i in range(3):
        assert rb.push(i) is None
    assert rb.is_full() and list(rb) == [0, 1, 2]
    assert rb.push(3) == 0                 # overwrite oldest
    assert rb.push(4) == 1
    assert list(rb) == [2, 3, 4]
    assert rb.pop() == 2 and rb.pop() == 3
    rb.push(5); rb.push(6)
    assert list(rb) == [4, 5, 6]
    assert len(rb) == 3


def test_ring_matches_reference_model():
    rng = random.Random(0)
    for cap in (1, 2, 5, 17):
        rb, ref = RingBuffer(cap), []
        for step in range(2000):
            if rng.random() < 0.6:
                ev = rb.push(step)
                ref.append(step)
                exp = ref.pop(0) if len(ref) > cap else None
                assert ev == exp
            elif ref:
                assert rb.pop() == ref.pop(0)
            assert list(rb) == ref and rb.peek() == (ref[0] if ref else None)


def test_ring_empty_pop_raises():
    try:
        RingBuffer(2).pop()
        assert False
    except IndexError:
        pass


# ---------------- BinaryHeap ------------------------------------------------
def test_heap_matches_heapq():
    rng = random.Random(1)
    h, ref = BinaryHeap(), []
    for _ in range(5000):
        if rng.random() < 0.55 or not ref:
            x = (rng.randint(0, 100), rng.random())
            h.push(x); heapq.heappush(ref, x)
        else:
            assert h.pop() == heapq.heappop(ref)
        assert h.peek() == (ref[0] if ref else None)
    out = [h.pop() for _ in range(len(h))]
    assert out == sorted(out)


# ---------------- Schedulers / simulator -----------------------------------
def tiny_topics():
    return [
        TopicSpec("hi", 100, 100, priority=10, depth=5, deadline_s=0.01),
        TopicSpec("lo", 10, 50_000, priority=1, depth=2, deadline_s=0.2),
    ]


def test_strict_priority_serves_high_first():
    topics = tiny_topics()
    s = make_scheduler("strict", topics)
    s.enqueue(Message(1, 0, 0.0, 50_000), 0.0)
    s.enqueue(Message(0, 0, 0.0, 100), 0.0)
    assert s.next_message(0.0).topic == 0


def test_aging_eventually_serves_low_priority():
    topics = tiny_topics()
    s = make_scheduler("aging", topics, alpha=10.0)
    s.enqueue(Message(1, 0, 0.0, 50_000), 0.0)      # lo waits since t=0
    # hi keeps getting served and re-arriving; after (10-1)/10 = 0.9 s of
    # waiting, lo must win.
    t, winner = 0.0, None
    seq = 0
    while t < 2.0:
        s.enqueue(Message(0, seq, t, 100), t); seq += 1
        m = s.next_message(t)
        if m.topic == 1:
            winner = t
            break
        s.on_complete(m, t)
        t += 0.01
    assert winner is not None and 0.85 <= winner <= 0.95, winner


def test_transmit_slot_protects_inflight_message():
    topics = tiny_topics()
    s = make_scheduler("strict", topics)
    first = Message(1, 0, 0.0, 50_000)
    s.enqueue(first, 0.0)
    assert s.next_message(0.0) is first                 # now on the wire
    for k in range(1, 5):                               # flood lo topic
        ev = s.enqueue(Message(1, k, 0.01 * k, 50_000), 0.01 * k)
        assert ev is not first
    assert s.next_message(0.05) is first


def test_conservation_all_policies():
    """Every published message is delivered, dropped, or left nowhere."""
    sc = load_scenario(os.path.join(HERE, "..", "scenarios", "warehouse_amr.json"))
    sc["duration_s"] = 3.0
    specs = sc["topic_specs"]
    arr = generate(sc)
    cap = nominal_load_Bps(specs) / 1.5
    for p in POLICIES:
        r = simulate(specs, arr, make_scheduler(p, specs), cap,
                     sc["fragment_bytes"], sc["duration_s"])
        assert len(r.delivered) + len(r.dropped) == len(arr), p
        for m in r.delivered:
            assert m.t_done >= m.t_pub
        # the link can never carry more than capacity x time
        assert r.bytes_sent <= cap * r.end_time_s * 1.0001
        # every byte on the wire was either delivered or wasted
        for prot in (True, False):
            r2 = simulate(specs, arr, make_scheduler(p, specs, protect_inflight=prot),
                          cap, sc["fragment_bytes"], sc["duration_s"])
            assert r2.bytes_sent == sum(m.size for m in r2.delivered) + r2.wasted_bytes, (p, prot)


def test_euroc_loader(tmp_path=None):
    import tempfile
    d = tempfile.mkdtemp() if tmp_path is None else str(tmp_path)
    os.makedirs(os.path.join(d, "imu0")); os.makedirs(os.path.join(d, "cam0"))
    t0 = 1403636579758555392
    with open(os.path.join(d, "imu0", "data.csv"), "w") as f:
        f.write("#timestamp [ns],w_RS_S_x [rad s^-1],w_RS_S_y,w_RS_S_z,a_x,a_y,a_z\n")
        for k in range(400):
            f.write(f"{t0 + k * 5_000_000},0,0,0,0,0,9.8\n")
    with open(os.path.join(d, "cam0", "data.csv"), "w") as f:
        f.write("#timestamp [ns],filename\n")
        for k in range(40):
            f.write(f"{t0 + k * 50_000_000},{t0 + k * 50_000_000}.png\n")
    sc = load_scenario(os.path.join(HERE, "..", "scenarios", "warehouse_amr.json"))
    sc["duration_s"] = 1.0
    real = load_euroc(d, sc)
    assert len(real["/imu/data"]) == 200 and len(real["/camera/image_raw"]) == 20
    arr = generate(sc, real_timestamps=real)
    assert sum(1 for m in arr if m.topic == 0) == 200


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
