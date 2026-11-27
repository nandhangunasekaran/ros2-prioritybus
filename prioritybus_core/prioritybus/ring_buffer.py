"""
Fixed-capacity circular buffer (ring buffer) with overwrite-oldest semantics.

This mirrors ROS 2 QoS `KEEP_LAST(depth)`: each topic keeps only the newest
`depth` messages. When a new message arrives and the buffer is full, the
oldest message is evicted (and returned so the caller can count the drop).

Storage is a pre-allocated Python list of size `capacity`; nothing is ever
appended or shifted, so every operation is O(1) and memory is bounded by
O(capacity) for the lifetime of the buffer.

      head (oldest)              tail (next write slot)
         v                          v
    [ m3 | m4 | m5 | -- | -- | m1 | m2 ]   <- indices wrap modulo capacity
"""


class RingBuffer:
    __slots__ = ("_buf", "_cap", "_head", "_size")

    def __init__(self, capacity):
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        self._buf = [None] * capacity  # pre-allocated: O(capacity) space, once
        self._cap = capacity
        self._head = 0  # index of the oldest element
        self._size = 0

    # ---- core operations, all O(1) ----------------------------------------
    def push(self, item):
        """Append `item` at the tail.

        Returns the evicted (oldest) item if the buffer was full, else None.
        """
        tail = (self._head + self._size) % self._cap
        if self._size == self._cap:
            evicted = self._buf[self._head]  # tail == head when full
            self._buf[tail] = item
            self._head = (self._head + 1) % self._cap
            return evicted
        self._buf[tail] = item
        self._size += 1
        return None

    def pop(self):
        """Remove and return the oldest item. Raises IndexError if empty."""
        if self._size == 0:
            raise IndexError("pop from empty RingBuffer")
        item = self._buf[self._head]
        self._buf[self._head] = None  # drop reference so it can be freed
        self._head = (self._head + 1) % self._cap
        self._size -= 1
        return item

    def peek(self):
        """Return the oldest item without removing it (None if empty)."""
        return self._buf[self._head] if self._size else None

    # ---- helpers -----------------------------------------------------------
    def __len__(self):
        return self._size

    def is_empty(self):
        return self._size == 0

    def is_full(self):
        return self._size == self._cap

    @property
    def capacity(self):
        return self._cap

    def __iter__(self):
        """Iterate oldest -> newest (O(n), used only for inspection/tests)."""
        for i in range(self._size):
            yield self._buf[(self._head + i) % self._cap]

    def __repr__(self):
        return f"RingBuffer(cap={self._cap}, items={list(self)})"
