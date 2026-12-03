"""Admission is deliberately approximate; a sampled watermark isn't a hard DB quota."""
from __future__ import annotations

import threading
import time
from contextlib import contextmanager


class Overload(Exception):
    def __init__(self, status, reason):
        super().__init__(reason)
        self.status, self.reason = status, reason


class Admission:
    def __init__(self, low, high, concurrency, rate, burst, stale=5, clock=time.monotonic):
        if not (0 <= low < high and min(concurrency, rate, burst, stale) > 0):
            raise ValueError("invalid admission configuration")
        self.low, self.high, self.rate, self.burst = low, high, rate, burst
        self.stale, self.clock = stale, clock
        self.sampled = None
        self.closed = True
        self.lock = threading.Lock()
        self.permits = threading.BoundedSemaphore(concurrency)
        self.buckets = {}  # bounded by the configured principals, never user input
        self.rejections = {429: 0, 503: 0}

    def observe(self, pending):
        with self.lock:
            self.sampled = self.clock()
            if pending >= self.high:
                self.closed = True
            elif pending <= self.low:
                self.closed = False

    def _reject(self, status, reason):
        self.rejections[status] += 1
        raise Overload(status, reason)

    @contextmanager
    def admit(self, owner):
        with self.lock:
            now = self.clock()
            if self.closed or self.sampled is None or now - self.sampled > self.stale:
                self._reject(503, "queue intake temporarily paused")
            tokens, last = self.buckets.get(owner, (self.burst, now))
            tokens = min(self.burst, tokens + (now - last) * self.rate)
            if tokens < 1:
                self._reject(429, "caller submission quota exceeded")
            if not self.permits.acquire(blocking=False):
                self._reject(503, "submission capacity busy")
            self.buckets[owner] = (tokens - 1, now)
        try:
            yield
        finally:
            self.permits.release()
