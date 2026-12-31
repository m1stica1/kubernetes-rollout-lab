import asyncio
from io import StringIO
import json
from pathlib import Path
import threading
import unittest
from unittest.mock import patch

from app import make_server
from scripts import continuous_load as load


class ContinuousClientTests(unittest.IsolatedAsyncioTestCase):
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

    async def test_real_http_responses(self):
        loop = asyncio.get_running_loop()
        connect = loop.sock_connect
        for version, expected in (("v1", (200, "v1", "ok")), ("v3", (503, "v3", "http"))):
            manifest = Path(__file__).resolve().parents[1] / "releases" / f"{version}.json"
            with make_server("127.0.0.1", 0, manifest) as server:
                worker = threading.Thread(target=server.serve_forever, daemon=True)
                worker.start()
                try:
                    async def local(sock, address):
                        self.assertEqual(address, ("127.0.0.1", 8080))
                        return await connect(sock, ("127.0.0.1", server.server_port))

                    with patch.object(loop, "sock_connect", side_effect=local), patch.object(load, "source_port", return_value=0):
                        self.assertEqual(await load.request("127.0.0.1", 0), expected)
                finally:
                    await asyncio.to_thread(server.shutdown)
                    worker.join(timeout=3)

    async def test_single_attempt_no_retry_or_redirect(self):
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
                result = await self.exchange(head.encode() + body)
                self.assertEqual(result[2], outcome)

    async def exchange(self, reply):
        loop = asyncio.get_running_loop()
        with patch.object(load.socket, "socket") as factory, \
                patch.object(loop, "sock_connect") as connect, \
                patch.object(loop, "sock_sendall") as send, \
                patch.object(loop, "sock_recv", side_effect=[reply[:6], reply[6:], b""]):
            sock = factory.return_value.__enter__.return_value
            result = await load.request("127.0.0.1", 11)
            sock.bind.assert_called_once_with(("0.0.0.0", 4107))
            connect.assert_awaited_once_with(sock, ("127.0.0.1", 8080))
            send.assert_awaited_once_with(sock, load.REQUEST)
            factory.return_value.__exit__.assert_called_once()
            return result

    async def test_broken_http_frames_never_count_as_success(self):
        for reply in (
            b"malformed\r\n\r\n",
            b"HTTP/1.0 200 OK\r\nContent-Length: 5000\r\n\r\n",
            b"HTTP/1.0 200 OK\r\nContent-Length: 10\r\n\r\nshort",
            b"HTTP/1.0 200 OK\r\nContent-Length: 1\r\n\r\nextra",
            b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n",
        ):
            self.assertNotEqual((await self.exchange(reply))[2], "ok")

    async def test_timeout_and_refused_connections_remain_visible(self):
        for error, outcome in ((TimeoutError, "timeout"), (ConnectionRefusedError, "transport")):
            with patch.object(asyncio.get_running_loop(), "sock_connect", side_effect=error) as connect, \
                    patch.object(load, "source_port", return_value=0):
                self.assertEqual(await load.request("127.0.0.1", 0), (0, "unknown", outcome))
                connect.assert_awaited_once()
