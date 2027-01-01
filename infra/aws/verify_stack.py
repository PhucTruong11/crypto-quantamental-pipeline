"""Post-deploy checks from Lightsail loopback. Never enable a scheduler."""

import argparse
import json
import time
from urllib.error import URLError
from urllib.request import urlopen


def read(port, path):
    with urlopen(f"http://127.0.0.1:{port}/{path}", timeout=5) as response:
        return json.load(response)


def verify(scheduled):
    health = read(8080, "api/v2/monitor/health")
    services = ["metadatabase", "dag_processor"]
    if scheduled:
        services.append("scheduler")
    for service in services:
        if health[service]["status"] != "healthy":
            raise ValueError(f"Airflow {service} unhealthy")
    if read(3012, "api/health")["database"] != "ok":
        raise ValueError("Grafana unhealthy")
    targets = read(9090, "api/v1/targets")["data"]["activeTargets"]
    if not {"quant", "web"} <= {
        t["labels"]["job"] for t in targets if t["health"] == "up"
    }:
        raise ValueError("Prometheus scrape failed")
    rules = [
        r for g in read(9090, "api/v1/rules")["data"]["groups"] for r in g["rules"]
    ]
    if len(rules) < 10 or any(r["health"] != "ok" for r in rules):
        raise ValueError("Missing or invalid Prometheus rules")
    for rule in rules:
        if rule["state"] == "firing":
            print("Active alert", rule["name"])
            if rule["name"] in {
                "QuantTargetDown",
                "QuantCollectorMissing",
                "QuantReleaseMissing",
            }:
                raise ValueError("Monitoring incomplete")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scheduled", action="store_true")
    args = parser.parse_args()
    deadline = time.monotonic() + 240
    # Two 30s scrapes and one rule evaluation after containers start.
    time.sleep(75)
    while True:
        try:
            verify(args.scheduled)
            return
        except (URLError, OSError, KeyError, ValueError) as exc:
            if time.monotonic() >= deadline:
                raise
            print("Waiting for stack", type(exc).__name__)
            time.sleep(10)


if __name__ == "__main__":
    main()
