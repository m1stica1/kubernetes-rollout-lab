"""Loopback HTTP/1.1 contract for the optional Istio path."""
from http.client import HTTPConnection
import json
from pathlib import Path
import select
import socket
from threading import Thread
import time
import unittest
from unittest.mock import Mock

from app import make_server
from scripts import continuous_load as load

ROOT = Path(__file__).resolve().parents[1]


class MeshTests(unittest.TestCase):
    def server(self, version):
        server = make_server("127.0.0.1", 0, ROOT / "releases" / f"{version}.json", mesh=True)
        worker = Thread(target=server.serve_forever, args=(.02,), daemon=True)
        worker.start()
        self.addCleanup(server.server_close)
        self.addCleanup(worker.join, 2)
        self.addCleanup(server.shutdown)
        return server

    def test_only_mesh_v3_can_serve_while_health_check_fails(self):
        for version in ("v1", "v2", "v3"):
            conn = HTTPConnection(*self.server(version).server_address, timeout=2)
            self.addCleanup(conn.close)
            conn.connect()
            first = conn.sock
            for path in ("/readyz", "/version", "/healthz", "/version"):
                conn.request("GET", path)
                response = conn.getresponse()
                fault = version == "v3" and path == "/healthz"
                self.assertEqual(response.status, 503 if fault else 200)
                self.assertEqual(json.load(response),
                                 {"version": version, "status": "unhealthy" if fault else "ok"})
                self.assertIs(conn.sock, first)

    def test_nonblocking_client_reuses_one_connection(self):
        server = self.server("v2")
        idle = []
        with socket.socket() as sock:
            for seq in range(12):
                item = load.MeshExchange(seq, "1-promote", time.monotonic_ns())
                if seq:
                    self.assertIs(load.take_idle(idle), sock)
                else:
                    item.connect(sock, server.server_address)
                result = None
                while result is None:
                    select.select([] if item.outgoing else [sock], [sock] if item.outgoing else [], [], .1)
                    result = item.outcome(sock, time.monotonic_ns())
                self.assertEqual(result, (200, "v2", "ok"))
                self.assertTrue(item.reusable)
                idle.append(sock)

    def test_fragmented_chunked_response_and_explicit_close(self):
        item = load.MeshExchange(0, "1-promote", 0)
        body = b'{"version":"v1","status":"ok"}'
        item.reply.extend(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
        for part in (body[:8], body[8:]):
            item.reply.extend(b"%x\r\n" % len(part) + part + b"\r\n")
            self.assertIsNone(item.read_frame())
        item.reply.extend(b"0\r\n\r\n")
        self.assertEqual(item.read_frame(), (200, "v1", "ok"))
        self.assertFalse(item.reusable)

    def test_malformed_framing_is_rejected(self):
        for fields in (b"Content-Length: 1\r\nContent-Length: 1", b"Content-Length: 5000",
                       b"Content-Length: 3\r\nTransfer-Encoding: chunked", b"Transfer-Encoding: gzip"):
            item = load.MeshExchange(0, "1-promote", 0)
            item.reply.extend(b"HTTP/1.1 200 OK\r\n" + fields + b"\r\n\r\n")
            self.assertEqual(item.read_frame(), (0, "unknown", "invalid"))
            self.assertFalse(item.reusable)

    def test_disconnect_mid_response_is_a_single_failure(self):
        item = load.MeshExchange(0, "1-rejected", 0)
        sock = Mock()
        sock.getsockopt.return_value = 0
        sock.send.return_value = len(load.MESH_REQUEST)
        sock.recv.side_effect = [b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort", b""]
        self.assertIsNone(item.outcome(sock, 0))
        self.assertEqual(item.outcome(sock, 1), (0, "unknown", "transport"))
        sock.send.assert_called_once_with(load.MESH_REQUEST)
        self.assertFalse(item.reusable)
