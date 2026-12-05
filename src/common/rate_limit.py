"""One shared token budget per host, including retried requests."""
import threading
import time


class TokenBucket:
    def __init__(self, rate_per_minute=1200, capacity=20):
        if rate_per_minute <= 0 or capacity <= 0:
            raise ValueError("Rate and capacity must be positive")
        self.rate, self.capacity = rate_per_minute / 60, capacity
        self.tokens, self.updated = float(capacity), time.monotonic()
        self.lock = threading.Lock()

    def acquire(self, weight=1):
        if not 0 < weight <= self.capacity:
            raise ValueError("Weight exceeds bucket capacity")
        while True:
            with self.lock:
                now = time.monotonic()
                self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
                self.updated = now
                if self.tokens >= weight:
                    self.tokens -= weight
                    return
                delay = (weight - self.tokens) / self.rate
            time.sleep(delay)


def request_hook(rate_per_minute=1200):
    buckets = {}
    lock = threading.Lock()

    def before(request):
        with lock:
            bucket = buckets.setdefault(request.url.host, TokenBucket(rate_per_minute))
        weight = 20 if request.url.path.endswith("exchangeInfo") else (2 if request.url.host == "data-api.binance.vision" else 1)
        bucket.acquire(weight)
    return before
