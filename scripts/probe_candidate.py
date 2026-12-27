"""Probe the failing pod directly from the in-cluster client, not via Service."""
import ipaddress
import json
import sys
from urllib.error import HTTPError
from urllib.request import build_opener, ProxyHandler


def validate_response(status, payload):
    if status != 503 or payload != {"version": "v3", "status": "unhealthy"}:
        raise ValueError(f"unexpected candidate health response: {status} {payload}")


def probe(ip, port=8080):
    # Pod IP comes from the isolated cluster API, never a user-supplied URL.
    address = ipaddress.ip_address(ip)
    host = f"[{address}]" if address.version == 6 else str(address)
    opener = build_opener(ProxyHandler({}))
    try:
        with opener.open(f"http://{host}:{port}/healthz", timeout=3) as response:
            validate_response(response.status, json.load(response))
    except HTTPError as error:
        with error:
            validate_response(error.code, json.load(error))


if __name__ == "__main__":
    probe(sys.argv[1])
    print("PASS: direct v3 Pod /healthz returned HTTP 503 with unhealthy v3 payload")
