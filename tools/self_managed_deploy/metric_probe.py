"""Verify that one OTLP gauge sample is counted once in the lab."""

import json
import time
from typing import TYPE_CHECKING

from tools.self_managed_deploy.cluster_probe import wait_for

if TYPE_CHECKING:
    from tools.self_managed_deploy.pilot_smoke import Pilot


def check_metric(pilot: "Pilot", team: int, token: str, marker: str) -> None:
    name = "pilot.worker.queue.depth"
    value = 42.125
    sample = {
        "timeUnixNano": str(time.time_ns()),
        "attributes": [{"key": "pilot.run", "value": {"stringValue": marker}}],
        "asDouble": value,
    }
    metric = {"name": name, "unit": "1", "gauge": {"dataPoints": [sample]}}
    resource = {
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "pilot"}}]},
        "scopeMetrics": [{"scope": {"name": "pilot"}, "metrics": [metric]}],
    }
    pilot.request("/i/v1/metrics", {"resourceMetrics": [resource]}, headers={"Authorization": f"Bearer {token}"})

    def measured() -> bool:
        for aggregation in ("sum", "avg"):
            query = {
                "metricName": name,
                "aggregation": aggregation,
                "filters": [{"key": "pilot.run", "scope": "attribute", "op": "eq", "value": marker}],
                "dateFrom": "-1h",
                "dateTo": "now",
                "interval": "minute",
            }
            series = pilot.request(f"/api/projects/{team}/metrics/query/", {"query": query}).json()["results"]
            if not series or (len(series) == 1 and series[0]["points"] == []):
                return False
            if (
                len(series) != 1
                or series[0]["metric_name"] != name
                or series[0]["unit"] != "1"
                or [point["value"] for point in series[0]["points"]] != [value]
            ):
                raise RuntimeError(f"Unexpected {aggregation} result for the synthetic gauge.")
        return True

    wait_for("Verified a single OTLP gauge value through both sum and average queries.", measured)


def check_query_languages(pilot: "Pilot", team: int, marker: str) -> None:
    root = f"/api/projects/{team}"
    label = json.dumps(marker)
    query = f'sum_over_time({{__name__="pilot.worker.queue.depth","pilot.run"={label}}}[15m])'

    def found() -> bool:
        end = time.time_ns()
        metrics = pilot.request(f"{root}/metrics/prometheus/api/v1/query", params={"query": query}).json()
        logs = pilot.request(
            f"{root}/logs/loki/api/v1/query_range",
            params={
                "query": f'{{service_name="pilot"}} |= {label}',
                "start": end - 900 * 10**9,
                "end": end,
                "limit": 2,
            },
        ).json()
        if metrics.get("status") != "success" or logs.get("status") != "success":
            raise RuntimeError("PromQL or LogQL did not return a successful query.")
        values = metrics["data"]["result"]
        streams = logs["data"]["result"]
        if not values or not streams:
            return False
        if len(values) != 1 or values[0]["metric"].get("pilot.run") != marker or float(values[0]["value"][1]) != 42.125:
            raise RuntimeError("The PromQL result did not match the synthetic gauge.")
        if len(streams) != 1 or [record[1] for record in streams[0]["values"]] != [marker]:
            raise RuntimeError("The LogQL result did not match the synthetic log.")
        return True

    wait_for("Read the original gauge and log through the project PromQL and LogQL endpoints.", found)
