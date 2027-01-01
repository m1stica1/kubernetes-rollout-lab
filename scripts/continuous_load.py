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
# Bound connection fan-out during mTLS setup. The replay still checks actual
# request starts, including any rate shortfall or gap caused by backpressure.
MESH_IN_FLIGHT = 8
MAX_SECONDS = 600
TIMEOUT_NS = 1_000_000_000
# Keep the same client/Service tuple from recurring across a normal rollout.
# The client Pod reserves higher ports for independently scheduled probes.
FIRST_PORT = 4096
PORT_COUNT = 50_000
SERVICE = "demo.rollout-lab.svc.cluster.local"
REQUEST = (f"GET /version HTTP/1.0\r\nHost: {SERVICE}:8080\r\nConnection: close\r\n\r\n").encode()
MESH_REQUEST = (f"GET /version HTTP/1.1\r\nHost: {SERVICE}:8080\r\n\r\n").encode()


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
    mesh = False
    reusable = False

    def __init__(self, seq, phase, sent):
        self.seq = seq
        self.phase = phase
        self.sent = sent
        self.request = MESH_REQUEST if self.mesh else REQUEST
        self.outgoing = self.request
        self.reply = bytearray()

    def connect(self, sock, address):
        sock.setblocking(False)
        if not self.mesh:
            sock.bind(("0.0.0.0", source_port(self.seq)))
        try:
            sock.connect(address)
        except BlockingIOError:
            pass

    def advance(self, sock):
        try:
            if self.outgoing:
                if len(self.outgoing) == len(self.request):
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
                if self.mesh:
                    result = self.read_frame()
                    if result is not None:
                        return result
            if self.mesh:
                return 0, "unknown", "transport"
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


@lru_cache(maxsize=128)
def mesh_headers(head):
    # One in-flight request per stream. Require an unambiguous end-of-message.
    status, _, fields = head.partition(b"\r\n")
    protocol, number, *_ = status.split()
    if protocol != b"HTTP/1.1" or len(number) != 3 or not number.isdigit():
        raise ValueError("Invalid HTTP/1.1 status")
    # Ignore per-request Envoy metadata while checking framing strictly.
    lengths = []
    encoding = []
    reusable = True
    for field in fields.split(b"\r\n"):
        name, sep, value = field.partition(b":")
        if not sep:
            raise ValueError("Malformed header")
        name = name.lower()
        if name == b"content-length":
            lengths.append(value.strip())
        elif name == b"transfer-encoding":
            encoding.append(value.strip().lower())
        elif name == b"connection" and b"close" in value.lower():
            reusable = False
    if encoding:
        if encoding != [b"chunked"] or lengths:
            raise ValueError("Invalid transfer encoding")
        return int(number), None, reusable
    length, = lengths
    if not length.isdigit() or not 0 <= int(length) <= 4096:
        raise ValueError("Invalid length")
    return int(number), int(length), reusable


def unchunk(body):
    """Return None while waiting for the rest of a chunked body."""
    data = bytearray()
    while True:
        line, sep, body = body.partition(b"\r\n")
        if not sep:
            return None
        length = int(line.partition(b";")[0], 16)
        if not 0 <= length <= 4096 - len(data):
            raise ValueError("Invalid chunk length")
        if len(body) < length + 2:
            return None
        if body[length:length+2] != b"\r\n":
            raise ValueError("Missing chunk delimiter")
        if not length:
            if len(body) != 2:
                raise ValueError("Unexpected trailing bytes")
            return bytes(data)
        data.extend(body[:length])
        body = body[length+2:]


class MeshExchange(Exchange):
    """Complete each HTTP/1.1 request at its frame boundary, without waiting for EOF."""
    mesh = True

    def read_frame(self):
        head, sep, body = bytes(self.reply).partition(b"\r\n\r\n")
        if not sep:
            return None
        try:
            if len(head) > 16384:
                raise ValueError("Oversized headers")
            code, length, reusable = mesh_headers(head)
            if length is None:
                body = unchunk(body)
                if body is None:
                    return None
            elif len(body) < length:
                return None
            elif len(body) != length:
                raise ValueError("Unexpected trailing bytes")
            self.reusable = reusable
            return classify(code, body)
        except (ValueError, HTTPException):
            return 0, "unknown", "invalid"


def take_idle(pool):
    # A closed idle stream can be discarded *before* starting a request.
    # Any later disconnect is counted as a failed attempt and never retried.
    while pool:
        sock = pool.pop()
        if not select.select([sock], [], [], 0)[0]:
            return sock
        sock.close()
    return None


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


def warm_pool(address):
    # Prove the initial route on each stream before entering the startup barrier.
    pool = []
    try:
        for i in range(MESH_IN_FLIGHT):
            sock = socket.create_connection(address, timeout=3)
            pool.append(sock)
            sock.setblocking(False)
            item = MeshExchange(i, "startup", time.monotonic_ns())
            result = None
            while result is None:
                select.select([] if item.outgoing else [sock], [sock] if item.outgoing else [], [], .1)
                result = item.outcome(sock, time.monotonic_ns())
            if result != (200, "v1", "ok") or not item.reusable:
                raise RuntimeError(f"Mesh warm-up failed: {result}")
        return pool
    except Exception:
        for sock in pool:
            sock.close()
        raise


def next_poll(wake, pending, stop, mesh):
    # A full pool cannot start a request at wake. Wait for I/O or the
    # oldest request timeout, even when the next send is already overdue.
    if not pending:
        return wake
    expiration = next(iter(pending.values())).sent + TIMEOUT_NS
    if stop or (mesh and len(pending) >= MESH_IN_FLIGHT):
        return expiration
    return min(wake, expiration)


def run(max_seconds=MAX_SECONDS, *, mesh=False):
    address = (socket.gethostbyname(SERVICE), 8080)
    idle = warm_pool(address) if mesh else []
    await_start(sys.stdin, sys.stderr)
    emit = RequestLog(sys.stdout).emit
    pending = {}  # Insertion order is also timeout order.
    exchange = MeshExchange if mesh else Exchange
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
        elapsed = time.monotonic_ns() - item.sent
        code, version, outcome = result if elapsed < TIMEOUT_NS else (0, "unknown", "timeout")
        if item.reusable and outcome == "ok" and len(idle) < 16:
            idle.append(sock)
        else:
            sock.close()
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
            if phase != "stop" and now >= wake and (not mesh or len(pending) < MESH_IN_FLIGHT):
                label = read_phase(sys.stdin, phase)
                if label != phase:
                    phase = label
                    emit(event="phase", phase=phase, us=(time.monotonic_ns() - start) // 1000)
                    if phase == "stop":
                        continue
                if len(pending) >= MAX_IN_FLIGHT:
                    raise RuntimeError("The load client cannot sustain the request rate")
                sent = time.monotonic_ns()
                reuse = take_idle(idle) if idle else None
                sock = reuse or socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                item = pending[sock] = exchange(count, phase, sent)
                count += 1
                try:
                    if reuse is None:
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
            until = next_poll(wake, pending, phase == "stop", mesh)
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
        for sock in idle:
            sock.close()
    emit(event="end", count=count)


if __name__ == "__main__":
    # Allow for setup, acknowledged phase changes and shutdown around a 600 s window.
    run(750 if "--soak" in sys.argv[1:] else MAX_SECONDS, mesh="--mesh" in sys.argv[1:])
