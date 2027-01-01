import csv
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from scripts import soak_resources as resources


class SoakResourceTests(unittest.TestCase):
    def test_node_cpu_delta_and_optional_conntrack(self):
        readings = ["private\n", "2048\nusage_usec 300\nuser_usec 100\n",
                    "4096\nusage_usec 15000300\nconntrack 100005\n"]
        stop = Mock()
        stop.is_set.side_effect = [False, False, True]
        with (
            tempfile.TemporaryDirectory() as folder,
            patch.object(resources.subprocess, "check_output", side_effect=readings),
            patch.object(resources.time, "monotonic_ns", side_effect=[1000000, 10001000000]),
        ):
            resources.record("node", Path(folder), stop)
            with (Path(folder) / "resources.csv").open(newline="", encoding="utf-8") as stream:
                first, second = csv.DictReader(stream)
        self.assertEqual(first["node_cpu_cores"], "")
        self.assertEqual(first["conntrack_entries"], "")
        self.assertEqual(second["monotonic_us"], "10001000")
        self.assertEqual(second["node_cpu_cores"], "1.5")
        self.assertEqual(second["node_memory_bytes"], "4096")
        self.assertEqual(second["conntrack_entries"], "100005")

    def test_host_cgroup_is_never_sampled(self):
        with patch.object(resources.subprocess, "check_output", return_value="host") as docker:
            with self.assertRaisesRegex(ValueError, "private"):
                resources.record("node", Path("."), Mock())
            docker.assert_called_once()


def pod(name, uid, cpu, memory, namespace="rollout-lab"):
    return {"podRef": {"name": name, "uid": uid, "namespace": namespace},
            "cpu": cpu, "memory": {"workingSetBytes": memory}}


class PodResourceTests(unittest.TestCase):
    def test_namespace_scope_roles_and_unreported_data(self):
        cpu = {"usageNanoCores": 250000000}
        pods = [
            pod("client", "a", cpu, 1024), pod("client-j", "b", cpu, 2048),
            pod("client", "c", cpu, 4096, "unrelated"), pod("demo-1", "d", cpu, 512),
            pod("demo-2", "e", {}, 256), pod("grafana-3", "f", {"usageNanoCores": 0}, 37),
            pod("prometheus-1", "g", cpu, None), pod("other", "h", cpu, 4000),
        ]
        row, _ = resources.pod_totals({"pods": pods}, {}, 12)
        self.assertEqual(row, {"monotonic_us": 12, "clients_cpu_cores": 0.5,
                               "clients_memory_bytes": 3072, "web_memory_bytes": 768,
                               "grafana_cpu_cores": 0, "grafana_memory_bytes": 37,
                               "prometheus_cpu_cores": 0.25})

    def test_fallback_requires_advancing_timestamp_and_stable_uid(self):
        def read(uid, seconds, spent, previous):
            cpu = {"usageCoreNanoSeconds": spent, "time": f"2027-01-01T10:00:{seconds:02}Z"}
            item = pod("exporter-a", uid, cpu, 600)
            return resources.pod_totals({"pods": [item]}, previous, 0)

        first, state = read("a", 0, 100, {})
        self.assertNotIn("exporter_cpu_cores", first)
        next_row, _ = read("a", 10, 1000000100, state)
        self.assertEqual(next_row["exporter_cpu_cores"], 0.1)
        for uid, seconds, spent in [("a", 0, 100), ("a", 10, 50), ("b", 10, 300)]:
            row, _ = read(uid, seconds, spent, state)
            self.assertNotIn("exporter_cpu_cores", row)

    def test_kubelet_retry_uses_the_dedicated_cluster_only(self):
        stop = Mock()
        stop.is_set.side_effect = [False, False, True]
        payload = json.dumps({"pods": [pod("demo-a", "a", {"usageNanoCores": 123}, 2048)]})
        with (
            tempfile.TemporaryDirectory() as folder,
            patch.object(resources.subprocess, "check_output",
                         side_effect=[TimeoutError(), payload]) as run,
            patch.object(resources.sys, "stderr"),
        ):
            resources.record_pods("lab-control-plane", Path(folder), stop, "lab.conf")
            with (Path(folder) / "pods.csv").open(newline="", encoding="utf-8") as stream:
                row, = csv.DictReader(stream)
        self.assertEqual(run.call_count, 2)
        self.assertEqual(run.call_args.args[0],
                         ["kubectl", "--kubeconfig", "lab.conf", "--context", "kind-lab",
                          "--request-timeout=3s", "get", "--raw",
                          "/api/v1/nodes/lab-control-plane/proxy/stats/summary"])
        self.assertEqual(row["web_memory_bytes"], "2048")
        self.assertEqual(row["clients_memory_bytes"], "")
