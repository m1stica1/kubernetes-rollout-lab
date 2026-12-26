"""Validate API observations for a stalled release (no mocked results)."""
import json
import sys


def validate(data, expected_image):
    status = data["status"]
    if status.get("observedGeneration") != data["metadata"]["generation"]:
        raise ValueError("deployment status does not describe the current generation")
    conditions = {condition["type"]: condition for condition in status.get("conditions", [])}
    progressing = conditions.get("Progressing", {})
    if (progressing.get("status"), progressing.get("reason")) != ("False", "ProgressDeadlineExceeded"):
        raise ValueError(f"rollout not proven stalled: {progressing}")
    if status.get("availableReplicas", 0) < data["spec"]["replicas"]:
        raise ValueError("old replica availability not preserved")
    if data["spec"]["template"]["spec"]["containers"][0]["image"] != expected_image:
        raise ValueError("Deployment target is not v3")


if __name__ == "__main__":
    validate(json.load(sys.stdin), sys.argv[1])
    print("PASS: v3 rollout stalled; desired old replica availability preserved")
