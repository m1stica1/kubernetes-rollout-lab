import csv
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
