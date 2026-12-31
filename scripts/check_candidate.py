"""Verify candidate Pod state and the actual Service EndpointSlice snapshot."""
import ipaddress
import json
import sys


def web_image(pod):
    return next((c["image"] for c in pod["spec"]["containers"] if c["name"] == "web"), None)


def running(pod, expected_ready):
    if pod["status"].get("phase") != "Running":
        return False
    conditions = {c["type"]: c["status"] for c in pod["status"].get("conditions", [])}
    web = next((c for c in pod["status"].get("containerStatuses", []) if c["name"] == "web"), {})
    return (
        conditions.get("Ready") == ("True" if expected_ready else "False")
        and web.get("ready") is expected_ready
        and "running" in web.get("state", {})
    )


def validate(pods, slices, bad_image, good_image, replicas):
    live = [p for p in pods["items"] if not p["metadata"].get("deletionTimestamp")]
    bad = [p for p in live if web_image(p) == bad_image]
    if len(bad) != 1 or not running(bad[0], False):
        raise ValueError("expected exactly one Running but unready v3 web pod")
    candidate = bad[0]
    candidate_ip = str(ipaddress.ip_address(candidate["status"]["podIP"]))
    validate_ready(live, slices, good_image, replicas, candidate)
    return candidate_ip


def validate_ready(live, slices, good_image, replicas, candidate=None):
    good = [p for p in live if web_image(p) == good_image and running(p, True)]
    good_by_uid = {p["metadata"]["uid"]: p for p in good}
    if len(good_by_uid) < replicas:
        raise ValueError("insufficient Running, Ready v2 pods")

    # The API selector scopes slices to this Service. Treat absent/unknown ready
    # as potentially routable (per EndpointSlice semantics), not as excluded.
    candidate_uid = candidate["metadata"]["uid"] if candidate else None
    candidate_ips = set()
    if candidate:
        candidate_ips.add(candidate["status"]["podIP"])
        candidate_ips.update(p["ip"] for p in candidate["status"].get("podIPs", []))
    ready_uids = set()
    for item in slices["items"]:
        if item["metadata"]["labels"].get("kubernetes.io/service-name") != "demo":
            raise ValueError("unexpected EndpointSlice Service")
        for endpoint in item.get("endpoints", []):
            if endpoint.get("conditions", {}).get("ready") is False:
                continue
            uid = endpoint.get("targetRef", {}).get("uid")
            if candidate and (uid == candidate_uid or candidate_ips.intersection(endpoint.get("addresses", []))):
                raise ValueError("v3 candidate has a potentially ready endpoint")
            if uid not in good_by_uid or endpoint.get("conditions", {}).get("ready") is not True:
                raise ValueError("ready endpoint is not proven to be a Ready v2 pod")
            pod = good_by_uid[uid]
            ips = {pod["status"]["podIP"]} | {p["ip"] for p in pod["status"].get("podIPs", [])}
            if not endpoint.get("addresses") or not set(endpoint["addresses"]).issubset(ips):
                raise ValueError("ready endpoint target and pod IP do not match")
            ready_uids.add(uid)
    if len(ready_uids) < replicas:
        raise ValueError("insufficient distinct, explicitly ready v2 endpoints")


def validate_promotion(pods, slices, good_image, replicas):
    current = pods["items"]
    if len(current) != replicas or any(p["metadata"].get("deletionTimestamp") for p in current):
        raise ValueError("the previous generation has not drained")
    validate_ready(current, slices, good_image, replicas)


if __name__ == "__main__":
    with open(sys.argv[1]) as pods_file, open(sys.argv[2]) as slices_file:
        ip = validate(json.load(pods_file), json.load(slices_file), sys.argv[3], sys.argv[4], int(sys.argv[5]))
    print("PASS: running v3 unready; v3 excluded from ready endpoints; ready v2 endpoints preserved", file=sys.stderr)
    print(ip)
