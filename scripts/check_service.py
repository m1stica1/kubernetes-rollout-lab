"""Probe the ClusterIP Service repeatedly, rejecting unexpected versions."""
import json
import sys
import time
from urllib.request import urlopen


def main():
    expected = sys.argv[1]
    count = int(sys.argv[2]) if len(sys.argv) > 2 else 12
    if count < 1:
        raise ValueError("sample count must be positive")
    for i in range(count):
        with urlopen("http://demo.rollout-lab.svc.cluster.local:8080/version", timeout=3) as response:
            data = json.load(response)
            if response.status != 200 or data != {"version": expected, "status": "ok"}:
                raise RuntimeError(f"sample {i + 1}: unexpected response {data}")
        time.sleep(0.25)
    print(f"PASS: {count}/{count} Service requests served {expected}")


if __name__ == "__main__":
    main()
