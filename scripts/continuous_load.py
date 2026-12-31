"""Fixed-rate Service traffic from the in-cluster client. Stream one JSON record per attempt."""
import asyncio
from functools import lru_cache
from http.client import HTTPException, parse_headers
from io import BytesIO
import json
import select
import socket
import sys
import time

CLIENTS = ("client", *(f"client-{suffix}" for suffix in "bcdefghij"))
CLIENT_RPS = 500
RPS = CLIENT_RPS * len(CLIENTS)
PERIOD_NS = 1_000_000_000 // CLIENT_RPS
# A full second of attempts can be waiting for connections during cold start.
MAX_IN_FLIGHT = 640
MAX_SECONDS = 600
# Keep the same client/Service tuple from recurring across a normal rollout.
# The client Pod reserves higher ports for independently scheduled probes.
FIRST_PORT = 4096
PORT_COUNT = 50_000
SERVICE = "demo.rollout-lab.svc.cluster.local"
REQUEST = (f"GET /version HTTP/1.0\r\nHost: {SERVICE}:8080\r\nConnection: close\r\n\r\n").encode()


@lru_cache(maxsize=16)
def classify(code, body):
    try:
        payload = json.loads(body)
    except ValueError:
        return code, "unknown", "invalid" if code == 200 else "http"
    version = payload.get("version") if isinstance(payload, dict) else None
    if version not in ("v1", "v2", "v3"):
        version = "unknown"
    if code != 200:
        return code, version, "http"
    if version == "unknown" or payload != {"version": version, "status": "ok"}:
        return code, version, "invalid"
    return code, version, "ok"


def source_port(seq):
    return FIRST_PORT + seq % PORT_COUNT


@lru_cache(maxsize=32)
def response_size(fields):
    headers = parse_headers(BytesIO(fields))
    size = int(headers.get("Content-Length", "-1"))
    if not 0 <= size <= 4096 or "Transfer-Encoding" in headers:
        raise ValueError("Unexpected response framing")
    return size


def parse_response(reply):
    head, separator, body = reply.partition(b"\r\n\r\n")
    if not separator or len(head) > 16384:
        return 0, "unknown", "invalid"
    status, _, fields = head.partition(b"\r\n")
    code = 0
    try:
        protocol, number, *_ = status.split()
        if protocol not in (b"HTTP/1.0", b"HTTP/1.1") or len(number) != 3 or not number.isdigit():
            raise ValueError("Malformed status line")
        code = int(number)
        if len(body) != response_size(fields):
            raise ValueError("Truncated or oversized body")
        return classify(code, body)
    except (ValueError, HTTPException):
        return code, "unknown", "invalid"


async def request(cluster_ip, seq):
    """One bounded HTTP/1.0 exchange with the lab Service. Never retry or follow redirects."""
    loop = asyncio.get_running_loop()
    try:
        async with asyncio.timeout(1):
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as conn:
                conn.setblocking(False)
                conn.bind(("0.0.0.0", source_port(seq)))
                await loop.sock_connect(conn, (cluster_ip, 8080))
                await loop.sock_sendall(conn, REQUEST)
                # HTTP/1.0 Connection: close. Read to EOF, including fragmented replies.
                reply = bytearray()
                while chunk := await loop.sock_recv(conn, 4096):
                    reply.extend(chunk)
                    if len(reply) > 16384 + 4 + 4096:
                        return 0, "unknown", "invalid"
                return parse_response(bytes(reply))
    except TimeoutError:
        return 0, "unknown", "timeout"
    except OSError:
        return 0, "unknown", "transport"


class RequestLog:
    """Batch completed requests over kubectl exec. Never delay control markers."""
    def __init__(self, stream):
        self.stream = stream
        self.lines = []

    def emit(self, **record):
        self.lines.append(json.dumps(record, separators=(",", ":")) + "\n")
        if record["event"] != "request" or record["seq"] == 0 or len(self.lines) >= 32:
            self.stream.write("".join(self.lines))
            self.stream.flush()
            self.lines.clear()


def read_phase(stream, current):
    # kubectl exec -i carries one line per transition. The runner waits for an
    # acknowledgement before sending another one, so no read-ahead is needed.
    if not select.select([stream], [], [], 0)[0]:
        return current
    label = stream.readline().strip()
    if not label:
        raise RuntimeError("Phase stream closed before stop")
    return label


def next_deadline(previous, now):
    # Correct small scheduling delays gradually. Never dump a backlog in one burst.
    return max(previous + PERIOD_NS, now - 50_000_000)


def await_start(control, ready):
    # Set up all ten exec sessions before starting the shared measurement.
    print("ready", file=ready, flush=True)
    if control.readline().strip() != "startup":
        raise RuntimeError("Missing startup signal")


async def run():
    # The Service already exists and keeps its ClusterIP throughout the Deployment changes.
    cluster_ip = socket.gethostbyname(SERVICE)
    await_start(sys.stdin, sys.stderr)
    emit = RequestLog(sys.stdout).emit
    pending = set()
    count = 0
    phase = "startup"
    start = time.monotonic_ns()

    async def sample():
        nonlocal count
        if phase == "stop":
            return
        seq, label = count, phase
        count += 1
        sent = time.monotonic_ns()
        code, version, outcome = await request(cluster_ip, seq)
        elapsed = (time.monotonic_ns() - sent) // 1000
        emit(event="request", seq=seq, phase=label, us=(sent - start) // 1000,
             elapsed_us=elapsed, http=code, version=version, outcome=outcome)

    deadline = start
    # All clients use the single kind node's monotonic clock.
    emit(event="phase", phase=phase, us=0, target_rps=CLIENT_RPS,
         client=socket.gethostname(), origin_us=start // 1000)
    async with asyncio.TaskGroup() as group:
        while time.monotonic_ns() - start < MAX_SECONDS * 1_000_000_000:
            label = read_phase(sys.stdin, phase)
            if label != phase:
                phase = label
                emit(event="phase", phase=phase, us=(time.monotonic_ns() - start) // 1000)
                if phase == "stop":
                    break
            if len(pending) >= MAX_IN_FLIGHT:
                raise RuntimeError("The load client cannot sustain the request rate")
            task = group.create_task(sample())
            pending.add(task)
            task.add_done_callback(pending.discard)
            now = time.monotonic_ns()
            deadline = next_deadline(deadline, now)
            await asyncio.sleep(max(PERIOD_NS // 2, deadline - now) / 1e9)
        else:
            raise TimeoutError("Rollout did not signal stop within the load window")
    emit(event="end", count=count)


if __name__ == "__main__":
    asyncio.run(run())
