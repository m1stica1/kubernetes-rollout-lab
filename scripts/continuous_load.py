"""Fixed-rate Service traffic from the in-cluster client. Stream one JSON record per attempt."""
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
TIMEOUT_NS = 1_000_000_000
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


class Exchange:
    """One HTTP/1.0 connection. A writable socket finishes connect and sends
    the request. A readable socket accumulates the response through EOF.
    """
    def __init__(self, seq, phase, sent):
        self.seq = seq
        self.phase = phase
        self.sent = sent
        self.outgoing = REQUEST
        self.reply = bytearray()

    def connect(self, sock, address):
        sock.setblocking(False)
        sock.bind(("0.0.0.0", source_port(self.seq)))
        try:
            sock.connect(address)
        except BlockingIOError:
            pass

    def advance(self, sock):
        try:
            if self.outgoing:
                if len(self.outgoing) == len(REQUEST):
                    error = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
                    if error:
                        raise OSError(error, "Service connection failed")
                n = sock.send(self.outgoing)
                if n == 0:
                    raise ConnectionError("Socket closed during send")
                self.outgoing = self.outgoing[n:]
                return None
            while chunk := sock.recv(4096):
                self.reply.extend(chunk)
                if len(self.reply) > 16384 + 4 + 4096:
                    return 0, "unknown", "invalid"
            return parse_response(bytes(self.reply))
        except BlockingIOError:
            return None

    def outcome(self, sock, now):
        if now - self.sent >= TIMEOUT_NS:
            return 0, "unknown", "timeout"
        try:
            return self.advance(sock)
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


def run(max_seconds=MAX_SECONDS):
    address = (socket.gethostbyname(SERVICE), 8080)
    await_start(sys.stdin, sys.stderr)
    emit = RequestLog(sys.stdout).emit
    pending = {}  # Insertion order is also timeout order.
    reading, writing = set(), set()
    count = 0
    phase = "startup"
    start = deadline = wake = time.monotonic_ns()
    emit(event="phase", phase=phase, us=0, target_rps=CLIENT_RPS,
         client=socket.gethostname(), origin_us=start // 1000)

    def finish(sock, result):
        item = pending.pop(sock)
        reading.discard(sock)
        writing.discard(sock)
        sock.close()
        elapsed = time.monotonic_ns() - item.sent
        code, version, outcome = result if elapsed < TIMEOUT_NS else (0, "unknown", "timeout")
        emit(event="request", seq=item.seq, phase=item.phase, us=(item.sent - start) // 1000,
             elapsed_us=elapsed // 1000, http=code, version=version, outcome=outcome)

    try:
        while phase != "stop" or pending:
            now = time.monotonic_ns()
            if now - start >= max_seconds * 1_000_000_000 and phase != "stop":
                raise TimeoutError("Rollout did not signal stop within the load window")
            while pending and now - next(iter(pending.values())).sent >= TIMEOUT_NS:
                oldest = next(iter(pending))
                finish(oldest, (0, "unknown", "timeout"))
            if phase != "stop" and now >= wake:
                label = read_phase(sys.stdin, phase)
                if label != phase:
                    phase = label
                    emit(event="phase", phase=phase, us=(time.monotonic_ns() - start) // 1000)
                    if phase == "stop":
                        continue
                if len(pending) >= MAX_IN_FLIGHT:
                    raise RuntimeError("The load client cannot sustain the request rate")
                sent = time.monotonic_ns()
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                item = pending[sock] = Exchange(count, phase, sent)
                count += 1
                try:
                    item.connect(sock, address)
                    writing.add(sock)
                except OSError:
                    finish(sock, (0, "unknown", "transport"))
                deadline = next_deadline(deadline, sent)
                wake = max(deadline, sent + PERIOD_NS // 2)

            # select accepts sub-millisecond waits. Deduct the time spent on
            # socket work from the next wait and never retry a failed request.
            if not pending and phase == "stop":
                break
            until = wake
            if pending:
                expiration = next(iter(pending.values())).sent + TIMEOUT_NS
                until = expiration if phase == "stop" else min(wake, expiration)
            delay = max(0, until - time.monotonic_ns()) / 1e9
            readable, writable, _ = select.select(reading, writing, [], delay)
            for sock in readable + writable:
                item = pending[sock]
                result = item.outcome(sock, time.monotonic_ns())
                if result is not None:
                    finish(sock, result)
                elif not item.outgoing and sock in writing:
                    writing.remove(sock)
                    reading.add(sock)
    finally:
        for sock in pending:
            sock.close()
    emit(event="end", count=count)


if __name__ == "__main__":
    # Allow for setup, acknowledged phase changes and shutdown around a 600 s window.
    run(750 if sys.argv[1:] == ["--soak"] else MAX_SECONDS)
