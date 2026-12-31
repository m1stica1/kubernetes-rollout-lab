import json
from pathlib import Path
import socket
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import urlopen

import yaml

from app import make_server
from scripts.check_state import validate
from scripts.continuous_load import FIRST_PORT, PORT_COUNT

ROOT = Path(__file__).resolve().parents[1]


class HealthContractTests(unittest.TestCase):
    def request(self, version, path):
        manifest = ROOT / 'releases' / f'{version}.json'
        with make_server('127.0.0.1', 0, manifest) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                url = f'http://127.0.0.1:{server.server_port}{path}'
                try:
                    with urlopen(url, timeout=3) as response:
                        return response.status, json.load(response)
                except HTTPError as error:
                    return error.code, json.load(error)
            finally:
                server.shutdown()
                worker.join(timeout=3)

    def test_server_accept_queue(self):
        with make_server('127.0.0.1', 0, ROOT / 'releases/v1.json') as server:
            self.assertEqual(server.worker_count, 8)
            self.assertGreaterEqual(server.request_queue_size, 512)

    def test_rendered_get_is_scoped_to_release_request_and_second(self):
        get = b"GET /version HTTP/1.0\r\nHost: demo\r\n\r\n"
        for version, status in (("v1", 200), ("v2", 200), ("v3", 503)):
            with make_server("127.0.0.1", 0, ROOT / f"releases/{version}.json") as server:
                reply = server.render(get, 1)
                self.assertTrue(reply.startswith(f"HTTP/1.0 {status} ".encode()))
                self.assertEqual(json.loads(reply.split(b"\r\n\r\n")[1])["version"], version)
                self.assertEqual(server.render(get, 1), reply)
                server.render(get, 2)
                self.assertTrue(server.render(get.replace(b"version", b"missing"), 2).startswith(b"HTTP/1.0 404 "))
                self.assertEqual(server.render.cache_info().hits, 1)
                self.assertEqual(server.render.cache_info().misses, 3)

    def test_fragmented_headers_do_not_block_other_requests(self):
        with make_server("127.0.0.1", 0, ROOT / "releases/v2.json") as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                with socket.create_connection(server.server_address, timeout=3) as sock:
                    sock.sendall(b"GET /ver")
                    with urlopen(f"http://127.0.0.1:{server.server_port}/healthz", timeout=3) as reply:
                        self.assertEqual(reply.status, 200)
                    sock.sendall(b"sion HTTP/1.0\r\n\r\n")
                    with sock.makefile("rb") as stream:
                        self.assertEqual(json.loads(stream.read().split(b"\r\n\r\n")[1])["version"], "v2")
            finally:
                server.shutdown()
                worker.join(timeout=3)

    def test_multiple_connections_read_one_release_per_server(self):
        release = {"version": "v2", "healthy": True}
        with patch("app.load_release", return_value=release) as read:
            with make_server("127.0.0.1", 0, "release.json") as server:
                worker = threading.Thread(target=server.serve_forever, daemon=True)
                worker.start()
                try:
                    for path in ("/", "/healthz", "/version") * 4:
                        with urlopen(f"http://127.0.0.1:{server.server_port}{path}", timeout=3) as reply:
                            self.assertEqual(json.load(reply), {"version": "v2", "status": "ok"})
                finally:
                    server.shutdown()
                    worker.join(timeout=3)
            read.assert_called_once_with("release.json")

    def test_unavailable_release_fails_readiness(self):
        with patch("app.load_release", side_effect=ValueError("Invalid manifest")):
            self.assertEqual(self.request("v1", "/healthz"), (503, {"status": "unavailable"}))

    def test_v1_is_ready(self):
        self.assertEqual(self.request('v1', '/healthz'), (200, {'version': 'v1', 'status': 'ok'}))

    def test_v2_serves_new_version(self):
        self.assertEqual(self.request('v2', '/version'), (200, {'version': 'v2', 'status': 'ok'}))

    def test_v3_fails_readiness(self):
        self.assertEqual(self.request('v3', '/healthz'), (503, {'version': 'v3', 'status': 'unhealthy'}))

    def test_unknown_path(self):
        self.assertEqual(self.request('v1', '/invalid')[0], 404)


class ManifestTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.objects = {x['kind']: x for x in yaml.safe_load_all((ROOT / 'manifests/workload.yaml').read_text())}

    def test_service_matches_deployment_not_client(self):
        deployment = self.objects['Deployment']['spec']
        service = self.objects['Service']['spec']
        self.assertEqual(service['type'], 'ClusterIP')
        self.assertEqual(service['selector'], deployment['selector']['matchLabels'])
        self.assertEqual(service['selector'], deployment['template']['metadata']['labels'])
        self.assertNotEqual(service['selector'], self.objects['Pod']['metadata']['labels'])

    def test_probe_ports_are_separate_from_load_in_client_pod_only(self):
        client = self.objects['Pod']['spec']['securityContext']
        self.assertEqual(client['sysctls'], [{
            'name': 'net.ipv4.ip_local_port_range', 'value': f'{FIRST_PORT + PORT_COUNT} 65535'
        }])
        web = self.objects['Deployment']['spec']['template']['spec']['securityContext']
        self.assertNotIn('sysctls', web)

    def test_rolling_update_preserves_replicas(self):
        spec = self.objects['Deployment']['spec']
        self.assertEqual(spec['replicas'], 2)
        self.assertEqual(spec['strategy']['rollingUpdate'], {'maxUnavailable': 0, 'maxSurge': 1})
        self.assertGreater(spec['progressDeadlineSeconds'], 0)
        self.assertEqual(spec['template']['spec']['containers'][0]['readinessProbe']['httpGet']['path'], '/healthz')

    def test_bootstrap_precedes_release_and_keeps_the_client_isolated(self):
        labels = {kind: obj["metadata"]["labels"]["rollout-stage"] for kind, obj in self.objects.items()}
        self.assertEqual(labels, dict(Namespace="bootstrap", Pod="bootstrap",
                                      Service="bootstrap", Deployment="release"))
        client = self.objects["Pod"]["spec"]
        self.assertNotIn("volumeMounts", client["containers"][0])
        self.assertNotIn("volumes", client)
        spec = self.objects["Deployment"]["spec"]
        pod = spec["template"]["spec"]
        delay = pod["containers"][0]["lifecycle"]["preStop"]["sleep"]["seconds"]
        self.assertGreater(spec["minReadySeconds"], 0)
        self.assertLess(0, delay)
        self.assertLess(delay, pod["terminationGracePeriodSeconds"])

    def test_nonroot_no_service_token_and_no_external_service(self):
        for spec in (self.objects['Deployment']['spec']['template']['spec'], self.objects['Pod']['spec']):
            self.assertFalse(spec['automountServiceAccountToken'])
            self.assertTrue(spec['securityContext']['runAsNonRoot'])
            for container in spec['containers']:
                self.assertEqual(container['imagePullPolicy'], 'Never')
                self.assertFalse(container['securityContext']['allowPrivilegeEscalation'])
                self.assertTrue(container['securityContext']['readOnlyRootFilesystem'])
                self.assertIn('ALL', container['securityContext']['capabilities']['drop'])
        kind = yaml.safe_load((ROOT / 'manifests/kind.yaml').read_text())
        self.assertEqual(kind['networking']['apiServerAddress'], '127.0.0.1')


class FailureEvidenceTests(unittest.TestCase):
    def fixture(self):
        return {
            'metadata': {'generation': 3},
            'spec': {'replicas': 2, 'template': {'spec': {'containers': [{'image': 'demo:v3'}]}}},
            'status': {'observedGeneration': 3, 'availableReplicas': 2,
                       'conditions': [{'type': 'Progressing', 'status': 'False', 'reason': 'ProgressDeadlineExceeded'}]},
        }

    def test_accepts_matching_evidence(self):
        validate(self.fixture(), 'demo:v3')

    def test_rejects_stale_status(self):
        data = self.fixture()
        data['status']['observedGeneration'] = 2
        with self.assertRaises(ValueError):
            validate(data, 'demo:v3')

    def test_rejects_replica_loss(self):
        data = self.fixture()
        data['status']['availableReplicas'] = 1
        with self.assertRaises(ValueError):
            validate(data, 'demo:v3')

    def test_rejects_incorrect_rollout_reason(self):
        data = self.fixture()
        data['status']['conditions'][0]['reason'] = 'ReplicaSetUpdated'
        with self.assertRaises(ValueError):
            validate(data, 'demo:v3')


if __name__ == '__main__':
    unittest.main()
