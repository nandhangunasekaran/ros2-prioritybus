"""
Array-backed binary min-heap, written from scratch (no `heapq`).

Layout: node i has children 2i+1 and 2i+2 and parent (i-1)//2.

    push  : append at the end, sift up      -> O(log n)
    pop   : swap root with last, sift down  -> O(log n)
    peek  : read index 0                    -> O(1)

Entries are tuples compared lexicographically, so a key like
(priority_key, tie_break, payload...) gives deterministic ordering.

The broker uses this heap with *lazy deletion*: when a topic's key changes,
we push a fresh entry stamped with a new version number instead of searching
for and updating the old one (which would be O(n)). Stale entries are
discarded when they reach the top. See `schedulers.py`.
"""


class BinaryHeap:
    __slots__ = ("_a",)

    def __init__(self):
        self._a = []

    def push(self, item):
        a = self._a
        a.append(item)
        self._sift_up(len(a) - 1)

    def pop(self):
        a = self._a
        if not a:
            raise IndexError("pop from empty heap")
        last = a.pop()
        if not a:
            return last
        top = a[0]
        a[0] = last
        self._sift_down(0)
        return top

    def peek(self):
        return self._a[0] if self._a else None

    def __len__(self):
        return len(self._a)

    def is_empty(self):
        return not self._a

    def clear(self):
        self._a.clear()

    # ---- internals ---------------------------------------------------------
    def _sift_up(self, i):
        a = self._a
        item = a[i]
        while i > 0:
            parent = (i - 1) >> 1
            if item < a[parent]:
                a[i] = a[parent]  # move parent down, keep hole moving up
                i = parent
            else:
                break
        a[i] = item

    def _sift_down(self, i):
        a = self._a
        n = len(a)
        item = a[i]
        while True:
            left = 2 * i + 1
            if left >= n:
                break
            right = left + 1
            child = right if (right < n and a[right] < a[left]) else left
            if a[child] < item:
                a[i] = a[child]
                i = child
            else:
                break
        a[i] = item
