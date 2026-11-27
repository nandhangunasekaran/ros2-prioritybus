"""
Scheduling policies for the broker.

All policies answer one question every time the link becomes free:
    "whose fragment do we send next?"

FIFO            one shared ring buffer, oldest message first (baseline)
StrictPriority  per-topic ring buffers + heap keyed on static priority
AgingPriority   per-topic ring buffers + heap keyed on priority that grows
                with waiting time (our design: no starvation)
EDF             per-topic ring buffers + heap keyed on absolute deadline

Key trick for the heap-based policies
-------------------------------------
Aging means a topic's effective priority changes continuously:

    eff(t) = base + alpha * (now - wait_since)

Re-keying every topic on every decision would cost O(k). But `now`
is the same for every topic at a given decision, so ranking by eff(t) is
identical to ranking by the *time-independent* value

    key = alpha * wait_since - base        (smaller key = served first)

That value only changes when a topic's state changes (it becomes
backlogged, or completes a message). So the heap stays valid between
events and each decision is O(1) peek; each state change is O(log k).

Lazy deletion: on a state change we push a new (key, version, topic)
entry and bump the topic's version. Out-of-date entries are skipped when
they surface at the top. If stale entries pile up past 4k, the heap is
rebuilt from the k live entries, so heap size stays O(k).

Transmit slot (eviction livelock fix)
-------------------------------------
When a message starts transmitting it is moved out of the ring buffer into
a per-topic `tx_slot`. Without this, a large frame that needs longer to
send than the time until the next two frames arrive is evicted half-sent,
its bytes are wasted, and the topic retries forever (we observed goodput
collapsing from 22.7 MB/s to 0.6 MB/s at 1.5x overload). With the slot,
a topic holds at most depth + 1 messages.
"""
from .binary_heap import BinaryHeap
from .ring_buffer import RingBuffer


class Scheduler:
    name = "base"

    def __init__(self, topics):
        self.topics = topics
        self.buffered_bytes = 0
        self.peak_buffered_bytes = 0

    def enqueue(self, msg, now):
        """Store a newly published message. Returns the evicted msg or None."""
        raise NotImplementedError

    def next_message(self, now):
        """Message whose next fragment should be transmitted (or None)."""
        raise NotImplementedError

    def on_complete(self, msg, now):
        """Called when the last fragment of `msg` has been transmitted."""
        raise NotImplementedError

    def _account(self, added, removed):
        self.buffered_bytes += added - removed
        if self.buffered_bytes > self.peak_buffered_bytes:
            self.peak_buffered_bytes = self.buffered_bytes


# ---------------------------------------------------------------------------
class FIFOScheduler(Scheduler):
    """Naive baseline: one shared circular buffer in arrival order."""
    name = "FIFO"

    def __init__(self, topics, protect_inflight=True):
        super().__init__(topics)
        self.queue = RingBuffer(sum(t.depth for t in topics))
        self.protect_inflight = protect_inflight
        self.tx_slot = None

    def enqueue(self, msg, now):
        evicted = self.queue.push(msg)
        self._account(msg.size, evicted.size if evicted else 0)
        return evicted

    def next_message(self, now):
        if not self.protect_inflight:
            return self.queue.peek()
        if self.tx_slot is None and not self.queue.is_empty():
            self.tx_slot = self.queue.pop()
        return self.tx_slot

    def on_complete(self, msg, now):
        if self.protect_inflight:
            self.tx_slot = None
        else:
            self.queue.pop()
        self._account(0, msg.size)


# ---------------------------------------------------------------------------
class _HeapScheduler(Scheduler):
    """Per-topic ring buffers + a min-heap over topics with lazy deletion."""

    def __init__(self, topics, protect_inflight=True):
        super().__init__(topics)
        self.protect_inflight = protect_inflight  # False = ablation (livelock)
        k = len(topics)
        self.buffers = [RingBuffer(t.depth) for t in topics]
        self.tx_slot = [None] * k         # message currently being sent
        self.heap = BinaryHeap()
        self.version = [0] * k
        self.wait_since = [0.0] * k
        self.heap_pushes = 0
        self.stale_pops = 0
        self.rebuilds = 0

    def key(self, ti):
        raise NotImplementedError

    def current(self, ti):
        """Message this topic would send next (slot first, then oldest)."""
        return self.tx_slot[ti] or self.buffers[ti].peek()

    def backlogged(self, ti):
        return self.tx_slot[ti] is not None or not self.buffers[ti].is_empty()

    def _refresh(self, ti):
        """Topic `ti` changed state: invalidate old heap entry, push new."""
        self.version[ti] += 1
        if self.backlogged(ti):
            self.heap.push((self.key(ti), self.version[ti], ti))
            self.heap_pushes += 1
            if len(self.heap) > 4 * len(self.topics) + 8:
                self._rebuild()

    def _rebuild(self):
        """Drop stale entries; O(k log k), but only after > 3k + 8 pushes,
        so amortised O(log k) per push."""
        self.heap.clear()
        for ti in range(len(self.topics)):
            if self.backlogged(ti):
                self.heap.push((self.key(ti), self.version[ti], ti))
        self.rebuilds += 1

    def enqueue(self, msg, now):
        ti = msg.topic
        was_backlogged = self.backlogged(ti)
        evicted = self.buffers[ti].push(msg)
        self._account(msg.size, evicted.size if evicted else 0)
        if not was_backlogged:
            self.wait_since[ti] = now     # topic just became backlogged
            self._refresh(ti)
        elif evicted is not None and self.tx_slot[ti] is None:
            self._refresh(ti)             # head changed (oldest was evicted)
        return evicted

    def next_message(self, now):
        heap = self.heap
        while not heap.is_empty():
            _, ver, ti = heap.peek()
            if ver != self.version[ti] or not self.backlogged(ti):
                heap.pop()                # stale entry: lazy deletion
                self.stale_pops += 1
                continue
            if not self.protect_inflight:
                return self.buffers[ti].peek()   # head stays evictable
            if self.tx_slot[ti] is None:  # start sending this topic's head;
                self.tx_slot[ti] = self.buffers[ti].pop()  # same msg, same key
            return self.tx_slot[ti]
        return None

    def on_complete(self, msg, now):
        ti = msg.topic
        if self.protect_inflight:
            self.tx_slot[ti] = None
        else:
            self.buffers[ti].pop()
        self._account(0, msg.size)
        self.wait_since[ti] = now         # served: reset its waiting clock
        self._refresh(ti)


class StrictPriorityScheduler(_HeapScheduler):
    name = "Strict priority"

    def key(self, ti):
        return (-self.topics[ti].priority, self.current(ti).t_pub)


class AgingPriorityScheduler(_HeapScheduler):
    """Effective priority = base + alpha * time spent waiting for service."""
    name = "Priority + aging"

    def __init__(self, topics, alpha=10.0, protect_inflight=True):
        super().__init__(topics, protect_inflight)
        self.alpha = alpha  # priority levels gained per second of waiting

    def key(self, ti):
        base = self.topics[ti].priority
        return (self.alpha * self.wait_since[ti] - base, -base)


class EDFScheduler(_HeapScheduler):
    name = "EDF"

    def key(self, ti):
        return (self.current(ti).t_pub + self.topics[ti].deadline_s, ti)


POLICIES = {
    "fifo": FIFOScheduler,
    "strict": StrictPriorityScheduler,
    "aging": AgingPriorityScheduler,
    "edf": EDFScheduler,
}


def make_scheduler(name, topics, **kw):
    return POLICIES[name](topics, **kw)
