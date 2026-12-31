import select
import socket
import time
from io import StringIO
import json
from pathlib import Path
import threading
import unittest
from unittest.mock import Mock, patch

from app import make_server
from scripts import continuous_load as load


class ContinuousClientTests(unittest.TestCase):
    def test_clients_wait_for_shared_start_before_measuring(self):
        ready = StringIO()
        control = StringIO("startup\nv1\n")
        load.await_start(control, ready)
        self.assertEqual(ready.getvalue(), "ready\n")
        self.assertEqual(control.readline(), "v1\n")
        for invalid in ("", "stop\n", "v2\n"):
            with self.assertRaises(RuntimeError):
                load.await_start(StringIO(invalid), StringIO())

    def test_control_stream_keeps_current_phase_until_input(self):
        source = StringIO("rollback\nstop\n")
        with patch.object(load.select, "select", return_value=([], [], [])):
            self.assertEqual(load.read_phase(source, "rejected"), "rejected")
        with patch.object(load.select, "select", return_value=([source], [], [])):
            self.assertEqual(load.read_phase(source, "rejected"), "rollback")
            self.assertEqual(load.read_phase(source, "rollback"), "stop")
            with self.assertRaisesRegex(RuntimeError, "closed before stop"):
                load.read_phase(source, "restored")

    def test_log_batches_completions_and_flushes_control_markers(self):
        output = StringIO()
        log = load.RequestLog(output)
        log.emit(event="phase", phase="startup")
        log.emit(event="request", seq=0)
        self.assertEqual(len(output.getvalue().splitlines()), 2)
        for i in range(1, 32):
            log.emit(event="request", seq=i)
        self.assertEqual(len(output.getvalue().splitlines()), 2)
        log.emit(event="request", seq=32)
        self.assertEqual(len(output.getvalue().splitlines()), 34)
        log.emit(event="request", seq=33)
        log.emit(event="phase", phase="stop")
        self.assertEqual(len(output.getvalue().splitlines()), 36)
        log.emit(event="request", seq=34)
        log.emit(event="end", count=35)
        records = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual([r["seq"] for r in records if r["event"] == "request"], list(range(35)))
        self.assertEqual(records[-1], {"event": "end", "count": 35})

    def test_rate_and_capacity_for_one_second_of_pending_connections(self):
        self.assertEqual(load.RPS, 5000)
        self.assertEqual(len(set(load.CLIENTS)), 10)
        self.assertEqual(load.CLIENT_RPS, 500)
        self.assertEqual(load.PERIOD_NS, 2_000_000)
        self.assertGreater(load.MAX_IN_FLIGHT, load.CLIENT_RPS)

    def test_source_ports_stay_distinct_for_100_seconds(self):
        ports = [load.source_port(i) for i in range(100 * load.CLIENT_RPS)]
        self.assertEqual(len(set(ports)), 50_000)
        self.assertEqual(load.source_port(len(ports)), ports[0])

    def test_pacing_recovers_small_delays_and_bounds_backlog(self):
        self.assertEqual(load.next_deadline(0, 100_000), 2_000_000)
        self.assertEqual(load.next_deadline(0, 3_000_000), 2_000_000)
        self.assertEqual(load.next_deadline(0, 35_000_000), 2_000_000)
        self.assertEqual(load.next_deadline(0, 75_000_000), 25_000_000)

    def test_stop_drains_the_last_pending_request_without_starting_another(self):
        output = StringIO()
        now = 0

        def wait(reading, writing, errors, delay):
            nonlocal now
            now += round(delay * 1e9)
            return [], [], []

        with (
            patch.object(load.time, "monotonic_ns", side_effect=lambda: now),
            patch.object(load.socket, "gethostbyname", return_value="127.0.0.1"),
            patch.object(load.socket, "socket") as factory,
            patch.object(load, "await_start"),
            patch.object(load, "read_phase", side_effect=["startup", "stop"]),
            patch.object(load.select, "select", side_effect=wait),
            patch.object(load.sys, "stdout", output),
        ):
            load.run()
        start, stop, last, end = map(json.loads, output.getvalue().splitlines())
        self.assertEqual((start["phase"], stop["phase"]), ("startup", "stop"))
        self.assertEqual(stop["us"], 2000)
        self.assertEqual((last["seq"], last["phase"], last["us"]), (0, "startup", 0))
        self.assertEqual((last["outcome"], last["elapsed_us"]), ("timeout", 1_000_000))
        self.assertEqual(end, {"event": "end", "count": 1})
        factory.assert_called_once()
        factory.return_value.close.assert_called_once()

    def test_real_http_responses(self):
        for version, expected in (("v1", (200, "v1", "ok")), ("v3", (503, "v3", "http"))):
            manifest = Path(__file__).resolve().parents[1] / "releases" / f"{version}.json"
            with make_server("127.0.0.1", 0, manifest) as server:
                worker = threading.Thread(target=server.serve_forever, daemon=True)
                worker.start()
                try:
                    item = load.Exchange(0, "startup", time.monotonic_ns())
                    with socket.socket() as sock, patch.object(load, "source_port", return_value=0):
                        item.connect(sock, server.server_address)
                        result = None
                        while result is None:
                            select.select([] if item.outgoing else [sock],
                                          [sock] if item.outgoing else [], [], 1)
                            result = item.outcome(sock, time.monotonic_ns())
                        self.assertEqual(result, expected)
                finally:
                    server.shutdown()
                    worker.join(timeout=3)

    def test_single_attempt_no_retry_or_redirect(self):
        for status, body, outcome in (
            (503, b'{"version":"v3","status":"unhealthy"}', "http"),
            (302, b"", "http"),
            (200, b"not json", "invalid"),
            (200, b'{"version":"v2","status":"unhealthy"}', "invalid"),
            (200, b'{"version":"v1","status":"ok","extra":true}', "invalid"),
            (200, b'{"version":"v2","status":"ok"}', "ok"),
        ):
            with self.subTest(status=status, body=body):
                head = f"HTTP/1.0 {status} Response\r\nContent-Length: {len(body)}\r\n\r\n"
                result = self.exchange(head.encode() + body)
                self.assertEqual(result[2], outcome)

    def exchange(self, reply):
        sock = Mock()
        sock.connect.side_effect = BlockingIOError
        sock.getsockopt.return_value = 0
        sock.send.return_value = len(load.REQUEST)
        sock.recv.side_effect = [reply[:6], BlockingIOError, reply[6:], b""]
        item = load.Exchange(11, "promote", 0)
        item.connect(sock, ("127.0.0.1", 8080))
        self.assertIsNone(item.outcome(sock, 0))
        self.assertIsNone(item.outcome(sock, 1))
        result = item.outcome(sock, 2)
        sock.bind.assert_called_once_with(("0.0.0.0", 4107))
        sock.connect.assert_called_once_with(("127.0.0.1", 8080))
        sock.send.assert_called_once_with(load.REQUEST)
        return result

    def test_partial_writes_resume_without_repeating_the_request(self):
        item = load.Exchange(1, "rollback", 0)
        sock = Mock()
        sock.getsockopt.return_value = 0
        sock.send.side_effect = [7, BlockingIOError, len(load.REQUEST) - 7]
        for now in range(3):
            self.assertIsNone(item.outcome(sock, now))
        self.assertEqual(item.outgoing, b"")
        self.assertEqual([x.args[0] for x in sock.send.call_args_list],
                         [load.REQUEST, load.REQUEST[7:], load.REQUEST[7:]])

    def test_broken_http_frames_never_count_as_success(self):
        for reply in (
            b"malformed\r\n\r\n",
            b"HTTP/1.0 200 OK\r\nContent-Length: 5000\r\n\r\n",
            b"HTTP/1.0 200 OK\r\nContent-Length: 10\r\n\r\nshort",
            b"HTTP/1.0 200 OK\r\nContent-Length: 1\r\n\r\nextra",
            b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n",
        ):
            self.assertNotEqual((self.exchange(reply))[2], "ok")

    def test_timeout_and_refused_connections_remain_visible(self):
        sock = Mock()
        item = load.Exchange(0, "v1", 10)
        self.assertEqual(item.outcome(sock, load.TIMEOUT_NS + 10), (0, "unknown", "timeout"))
        sock.getsockopt.assert_not_called()
        sock.getsockopt.return_value = 111
        self.assertEqual(item.outcome(sock, 15), (0, "unknown", "transport"))
        sock.send.assert_not_called()
        sock.getsockopt.side_effect = TimeoutError
        self.assertEqual(item.outcome(sock, 15), (0, "unknown", "timeout"))
