"""One bounded read-only dashboard test. Use only on the idle local P5-D copy."""
import gzip
import hashlib
import json
import math
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from urllib.request import Request, urlopen

URL = "http://127.0.0.1:13011/api/dashboard"


def fetch(gate):
    request = Request(URL, headers={"Accept-Encoding": "gzip"})
    gate.wait(timeout=15)
    start = time.monotonic()
    try:
        with urlopen(request, timeout=30) as response:
            body = response.read()
            elapsed = time.monotonic() - start
            if response.headers.get("Content-Encoding") != "gzip":
                raise ValueError("expected gzip")
        return elapsed, hashlib.sha256(body).hexdigest(), body
    except (OSError, ValueError) as error:
        return time.monotonic() - start, str(getattr(error, "code", type(error).__name__)), None


def main():
    failed = 0
    expiry = 0.0
    expected = set()
    with ThreadPoolExecutor(max_workers=20) as pool:
        for label, n, repeats in (("cold", 5, 1), ("warm5", 5, 3), ("warm10", 10, 3),
                                  ("warm20", 20, 3), ("expired", 20, 1)):
            if label == "expired":
                time.sleep(max(0, expiry - time.monotonic()))
            start = time.time()
            durations, digests, errors = [], set(), []
            for _ in range(repeats):
                gate = Barrier(n)
                seen = set()
                for duration, key, body in pool.map(fetch, [gate] * n):
                    if body is None:
                        errors.append(key)
                        continue
                    durations.append(duration)
                    if key not in seen:
                        plain = gzip.decompress(body)
                        data = json.loads(plain)
                        if data["preview"] or not data["bars"] or not data["flow"]:
                            raise ValueError("Expected populated Serving")
                        digests.add(hashlib.sha256(plain).hexdigest())
                        seen.add(key)
                        del data, plain
            if label == "cold":
                expiry = time.monotonic() + 62
            durations.sort()
            failed += len(errors)
            expected.update(digests)
            print(json.dumps(dict(phase=label, start=start, end=time.time(), ok=len(durations),
                                  errors=errors, hashes=sorted(digests),
                                  p95=durations[math.ceil(len(durations)*.95)-1] if durations else None,
                                  worst=max(durations, default=None))), flush=True)
    return int(failed > 0 or len(expected) != 1)


if __name__ == "__main__":
    raise SystemExit(main())
