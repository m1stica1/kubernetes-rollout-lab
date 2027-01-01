from io import BytesIO, StringIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import yaml

from monitoring import serve
from scripts import check_monitoring as checks, live_metrics as live


class MetricsTests(unittest.TestCase):
    def test_interrupted_client_write(self):
        reader = BytesIO(b"first\nsec")
        self.assertEqual(list(live.complete_lines(reader)), [b"first"])
        position = reader.tell()
        reader.seek(0, 2)
        reader.write(b"ond\nthird\n")
        reader.seek(position)
        self.assertEqual(list(live.complete_lines(reader)), [b"second", b"third"])

    def test_only_starts_in_window_count_and_wrong_version_is_an_error(self):
        m = live.Metrics()
        start = 10_000
        m.update("client", dict(event="phase", phase="startup", origin_us=0), start)
        m.update("client", dict(event="phase", phase="2-rejected"), start)
        m.update("client-b", dict(event="phase", phase="2-v2"), start)
        for t, version, status in ((start-1, "v2", 200), (start, "v2", 200), (start+5, "v3", 503),
                                   (start+9, "v1", 200), (start+600_000_000, "v2", 200)):
            m.update("client", dict(event="request", us=t, phase="2-rejected", version=version,
                                    http=status, outcome="ok", elapsed_us=300), start)
        self.assertEqual(m.counts, {("v2", "ok"): 1, ("v3", "error"): 1, ("v1", "error"): 1})
        text = m.render({}, {}, 250000)
        self.assertIn('rollout_phase{phase="rejected"} 1', text)
        self.assertIn('rollout_cycle 2', text)
        self.assertIn('rollout_request_duration_seconds_bucket{le="0.00025"} 0', text)
        self.assertIn('rollout_request_duration_seconds_bucket{le="0.0003"} 3', text)
        self.assertIn('rollout_request_duration_seconds_bucket{le="+Inf"} 3', text)
        self.assertIn('rollout_request_duration_seconds_count 3', text)
        self.assertNotIn('rollout_pod_memory_bytes', text)

    def test_does_not_invent_zero_cpu_while_a_new_pod_warms_up(self):
        with tempfile.TemporaryDirectory() as tmp:
            file = Path(tmp) / "pods.csv"
            file.write_text("monotonic_us,web_cpu_cores\n1000000,0.64\n11000000,\n")
            with patch.object(live.time, "monotonic_ns", return_value=15_000_000_000):
                self.assertEqual(live.latest(file)["web_cpu_cores"], "0.64")
            with patch.object(live.time, "monotonic_ns", return_value=35_000_000_000):
                self.assertNotIn("web_cpu_cores", live.latest(file))

    def test_final_snapshot_remains_readable(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(serve, "SNAPSHOT", Path(tmp) / "metrics"):
                serve.publish(StringIO('"first 0\\n"\n"second 1\\n"\n'))
                self.assertEqual(serve.SNAPSHOT.read_text(), "second 1\n")
                self.assertFalse(serve.SNAPSHOT.with_suffix(".tmp").exists())


class ProvisioningTests(unittest.TestCase):
    def test_cluster_only_stack_with_pinned_upstreams(self):
        root = checks.DASHBOARDS.parent
        specs = list(yaml.safe_load_all((root / "manifests.yaml").read_text()))
        deployments = {r["metadata"]["name"]: r["spec"]["template"]["spec"]
                       for r in specs if r["kind"] == "Deployment"}
        self.assertEqual(set(deployments), {"exporter", "prometheus", "grafana"})
        for name, pod in deployments.items():
            self.assertFalse(pod["automountServiceAccountToken"])
            self.assertTrue(pod["securityContext"]["runAsNonRoot"])
            if name != "exporter":
                self.assertRegex(pod["containers"][0]["image"], "@sha256:[0-9a-f]{64}$")
        services = [r["spec"] for r in specs if r["kind"] == "Service"]
        self.assertEqual(len(services), 3)
        self.assertTrue(all(s["type"] == "ClusterIP" for s in services))
        configs = {k: yaml.safe_load(v) for r in specs if r["kind"] == "ConfigMap"
                   for k, v in r["data"].items()}
        source = configs["prometheus.yaml"]["datasources"][0]
        self.assertEqual((source["uid"], source["url"]), (checks.SOURCE, "http://prometheus:9090"))
        job = configs["prometheus.yml"]["scrape_configs"][0]
        self.assertEqual(job["job_name"], "rollout")
        self.assertEqual(job["static_configs"][0]["targets"], ["exporter:9100"])

    def test_promtool_has_bounded_scratch_on_a_read_only_root(self):
        manifest = (checks.DASHBOARDS.parent / "manifests.yaml").read_text(encoding="utf-8")
        pod = next(r["spec"]["template"]["spec"] for r in yaml.safe_load_all(manifest)
                   if r["kind"] == "Deployment" and r["metadata"]["name"] == "prometheus")
        container = pod["containers"][0]
        self.assertTrue(container["securityContext"]["readOnlyRootFilesystem"])
        mounts = {m["mountPath"]: m for m in container["volumeMounts"]}
        self.assertTrue(mounts["/etc/prometheus"]["readOnly"])
        self.assertFalse(mounts["/tmp"].get("readOnly", False))
        volumes = {v["name"]: v for v in pod["volumes"]}
        self.assertEqual(volumes[mounts["/tmp"]["name"]]["emptyDir"]["sizeLimit"], "256Mi")

    def test_dashboard_queries_must_match_provisioned_source(self):
        api = checks.Grafana(12345)
        docs = [json.loads(p.read_bytes()) for p in checks.DASHBOARDS.glob("*.json")]
        saved = {"/dashboards/uid/" + doc["uid"]: {"dashboard": doc} for doc in docs}
        with patch.object(api, "get", side_effect=saved.__getitem__):
            queries = api.dashboards()
            self.assertEqual(len(queries), 58)
            self.assertEqual(len({(q[0], q[1]) for q in queries}), 27)
            docs[0]["panels"][0]["targets"][0]["expr"] = "vector(0)"
            with self.assertRaisesRegex(ValueError, "query drift"):
                api.dashboards()

    def test_wrong_version_totals_fail_even_when_the_aggregate_matches(self):
        api = checks.Grafana(12345)
        data = {"overall": {"requests": 5000, "errors": 0, "versions": {"v2": 5000}}}
        with patch.object(api, "scalar", side_effect=[1, 4999, 0, 0, 0, 5000]):
            with self.assertRaisesRegex(ValueError, "Version count mismatch"):
                checks.compare(api, data)
