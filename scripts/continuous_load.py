"""Fixed-rate Service traffic from the in-cluster client. Stream one JSON record per attempt."""
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection, HTTPException
import json
from pathlib import Path
import threading
import time

PHASE = Path("/control/phase")
RPS = 100
PERIOD_NS = 1_000_000_000 // RPS
# A full second of attempts can be waiting for connections during cold start.
MAX_IN_FLIGHT = 128
MAX_SECONDS = 600


def request():
    """Open one connection. No redirects, retries, or connection reuse."""
    conn = HTTPConnection("demo.rollout-lab.svc.cluster.local", 8080, timeout=1)
    code = 0
    try:
        conn.request("GET", "/version", headers={"Connection": "close"})
        response = conn.getresponse()
        code = response.status
        body = response.read(4097)
        try:
            payload = json.loads(body)
        except (ValueError, UnicodeError):
            return code, "unknown", "invalid" if code == 200 else "http"
        version = payload.get("version") if isinstance(payload, dict) else None
        if version not in ("v1", "v2", "v3"):
            version = "unknown"
        if code != 200:
            return code, version, "http"
        if version == "unknown" or payload != {"version": version, "status": "ok"}:
            return code, version, "invalid"
        return code, version, "ok"
    except TimeoutError:
        return code, "unknown", "timeout"
    except (OSError, HTTPException):
        return code, "unknown", "transport"
    finally:
        conn.close()


def emit(**record):
    print(json.dumps(record, separators=(",", ":")), flush=True)


def run():
    # Phase changes and request starts use the same monotonic clock inside the Pod.
    lock = threading.Lock()
    count = 0
    phase = "startup"
    start = time.monotonic_ns()

    def sample():
        nonlocal count
        with lock:
            if phase == "stop":
                return
            seq, label = count, phase
            count += 1
            sent = time.monotonic_ns()
        code, version, outcome = request()
        elapsed = (time.monotonic_ns() - sent) // 1000
        with lock:
            emit(event="request", seq=seq, phase=label, us=(sent - start) // 1000,
                 elapsed_us=elapsed, http=code, version=version, outcome=outcome)

    deadline = start
    emit(event="phase", phase=phase, us=0, target_rps=RPS)
    with ThreadPoolExecutor(max_workers=MAX_IN_FLIGHT) as workers:
        pending = set()
        while time.monotonic_ns() - start < MAX_SECONDS * 1_000_000_000:
            label = PHASE.read_text().strip()
            if label != phase:
                with lock:
                    phase = label
                    emit(event="phase", phase=phase, us=(time.monotonic_ns() - start) // 1000)
                if phase == "stop":
                    break
            # A slow request must not hide later completions or their exceptions.
            finished = {future for future in pending if future.done()}
            for future in finished:
                future.result()
            pending.difference_update(finished)
            if len(pending) >= MAX_IN_FLIGHT:
                raise RuntimeError("The load client cannot sustain the request rate")
            pending.add(workers.submit(sample))
            deadline += PERIOD_NS
            now = time.monotonic_ns()
            if deadline < now:  # Skip missed slots instead of creating a catch-up burst.
                deadline += ((now - deadline) // PERIOD_NS + 1) * PERIOD_NS
            time.sleep((deadline - now) / 1e9)
        else:
            raise TimeoutError("Rollout did not signal stop within the load window")
        for future in pending:
            future.result()
    emit(event="end", count=count)


if __name__ == "__main__":
    run()
