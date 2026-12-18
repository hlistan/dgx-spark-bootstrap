#!/usr/bin/env python3
"""Fetch the community Grafana dashboards at pinned revisions and adapt them to this box.

    python3 -I monitoring/grafana/vendor-dashboards.py      # rewrites monitoring/grafana/dashboards/*.json

Sources (both MIT / Apache, credited in monitoring/README.md):
- RodriMora/dgx-spark-grafana-dashboard: vLLM + node_exporter + nvidia_gpu_exporter for DGX Spark (GB10).
- Grafana.com 1860 "Node Exporter Full": the de-facto standard host dashboard.

Patches applied to the Spark dashboard (kept so a second vLLM model can be added without re-vendoring):
- a `model` variable over vLLM's `model_name` label, injected into every `vllm:*` selector;
- a stable uid/title so provisioning and links do not change between updates;
- a target output speed (variable `target_tps`, default 100 tok/s): a dashed line on OUTPUT TOKENS / SEC OVER TIME,
  which moves to a full-width band, and two gauges against it (mean speed vs target, dispersion vs target).
"""

import json
import re
import sys
import urllib.request
from pathlib import Path

SPARK_REPO, SPARK_SHA = "RodriMora/dgx-spark-grafana-dashboard", "0ea065652f861d4e7a7156bae2ee084ab491a2e8"
NODE_FULL_ID, NODE_FULL_REV = 1860, 45  # grafana.com revision numbers; the file's own "version" differs
OUT = Path(__file__).resolve().parent / "dashboards"


def get(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=60) as r:
        return json.load(r)


# Metric names can contain digits and capitals (e.g. vllm:e2e_request_latency_seconds_bucket): a narrower class
# cut the name at "e" and put the label selector in the middle of it, which broke the end-to-end latency panel.
VLLM_SEL = re.compile(r"(vllm:[a-zA-Z0-9_:]+)(\{([^}]*)\})?")


def scope_vllm(expr: str) -> str:
    def sub(m):
        name, inner = m.group(1), m.group(3)
        labels = 'model_name=~"$model"' + (f",{inner}" if inner else "")
        return f"{name}{{{labels}}}"

    return VLLM_SEL.sub(sub, expr)


def walk(panels):
    for p in panels:
        yield p
        yield from walk(p.get("panels", []))


TARGET_TPS = 100  # default output-token target, tok/s summed over all requests (operator's goal, 2026-12-18)
# Output tok/s at 30 s resolution over the dashboard range; the vllm:* selector gets the model scope below.
OUT_TPS = "sum(rate(vllm:generation_tokens_total[1m]))"


def gauge(pid: int, x: int, title: str, desc: str, expr: str, maxv: int, steps: list[tuple[str, float]]) -> dict:
    return {
        "id": pid,
        "type": "gauge",
        "title": title,
        "description": desc,
        "datasource": {"type": "prometheus", "uid": "prometheus"},
        "gridPos": {"h": 6, "w": 4, "x": x, "y": 13},
        "targets": [{"expr": expr, "refId": "A", "instant": True, "range": False, "editorMode": "code"}],
        "fieldConfig": {
            "defaults": {
                "color": {"mode": "thresholds"},
                "decimals": 0,
                "min": 0,
                "max": maxv,
                "noValue": "—",
                "thresholds": {"mode": "absolute", "steps": [{"color": c, "value": v} for c, v in steps]},
                "unit": "percent",
            },
            "overrides": [],
        },
        "options": {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "orientation": "auto",
            "showThresholdLabels": False,
            "showThresholdMarkers": True,
            "sizing": "auto",
            "minVizHeight": 75,
            "minVizWidth": 75,
        },
    }


def add_target_tps(d: dict) -> None:
    """Target output speed: a dashed line on the output tok/s graph and two gauges against it.

    The goal is a box that is always busy and never waiting, which shows as output tok/s steady near the target.
    Layout: the two gauges take the free slot next to the row-2 gauges (where the graph was), and the graph moves
    to a full-width band right under them; every panel below shifts down by its height.
    """
    d["templating"]["list"].append(
        {
            "name": "target_tps",
            "label": "Target output tok/s",
            "type": "textbox",
            "query": str(TARGET_TPS),
            "current": {"text": str(TARGET_TPS), "value": str(TARGET_TPS)},
            "description": "Output tokens/s target for the gauges and the dashed line (all requests summed)",
        },
    )
    panels = d["panels"]
    graph = next(p for p in panels if p.get("title") == "OUTPUT TOKENS / SEC OVER TIME")
    band = 7
    for p in panels:
        if p is not graph and p["gridPos"]["y"] >= 19:
            p["gridPos"]["y"] += band
    graph["gridPos"] = {"h": band, "w": 24, "x": 0, "y": 19}
    graph["description"] = (
        "Output (decode) tokens per second, all requests summed, against the target (dashed, variable "
        "Target output tok/s). Near optimal use is a line that stays close to the target: dips mean idle "
        "time or long prefills, spikes above it are short bursts."
    )
    graph["targets"].append(
        {"expr": "vector($target_tps)", "refId": "B", "legendFormat": "target", "editorMode": "code", "range": True}
    )
    graph["fieldConfig"]["overrides"].append(
        {
            "matcher": {"id": "byName", "options": "target"},
            "properties": [
                {"id": "color", "value": {"fixedColor": "#FF9830", "mode": "fixed"}},
                {"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [10, 10]}},
                {"id": "custom.lineWidth", "value": 2},
                {"id": "custom.fillOpacity", "value": 0},
            ],
        }
    )
    panels.append(
        gauge(
            201,
            16,
            "OUTPUT SPEED vs TARGET",
            "Mean output tok/s over the dashboard time range as % of the target (100 % = on target on average). "
            "Idle minutes count as 0 tok/s, so a box that waits for work scores low.",
            f"100 * avg_over_time({OUT_TPS}[$__range:30s]) / $target_tps",
            150,
            [("red", 0), ("orange", 70), ("green", 90)],
        )
    )
    panels.append(
        gauge(
            202,
            20,
            "DISPERSION vs TARGET",
            "How far output tok/s strays from the target over the dashboard time range: the root-mean-square "
            "deviation from the target, as % of the target, at 30 s resolution. 0 % = always exactly on target. "
            "It counts both an offset and instability, in either direction; see OUTPUT SPEED vs TARGET for which "
            "side. Green < 10 %, yellow < 25 %, red ≥ 25 %.",
            f"100 * sqrt(avg_over_time((({OUT_TPS} - $target_tps) ^ 2)[$__range:30s])) / $target_tps",
            100,
            [("green", 0), ("yellow", 10), ("red", 25)],
        )
    )


def spark_dashboard() -> dict:
    d = get(f"https://raw.githubusercontent.com/{SPARK_REPO}/{SPARK_SHA}/dashboards/dgx-spark-vllm.json")
    d.setdefault("templating", {}).setdefault("list", [])
    add_target_tps(d)
    for p in walk(d["panels"]):
        for t in p.get("targets", []):
            if "expr" in t:
                t["expr"] = scope_vllm(t["expr"])
    d.setdefault("templating", {}).setdefault("list", []).insert(
        0,
        {
            "name": "model",
            "label": "Model",
            "type": "query",
            "datasource": {"type": "prometheus", "uid": "prometheus"},
            "query": {"query": "label_values(vllm:num_requests_running, model_name)", "refId": "model"},
            "definition": "label_values(vllm:num_requests_running, model_name)",
            "refresh": 2,
            "includeAll": True,
            "multi": True,
            "current": {"text": "qwen3.8-27b", "value": ["qwen3.8-27b"]},
        },
    )
    d.update(uid="dgx-spark-vllm", title="DGX Spark — inference + GB10", id=None)
    d.setdefault("tags", []).extend(t for t in ["spark", "vllm", "gb10"] if t not in d.get("tags", []))
    return d


def node_full() -> dict:
    d = get(f"https://grafana.com/api/dashboards/{NODE_FULL_ID}/revisions/{NODE_FULL_REV}/download")
    d.update(id=None)
    return d


def main() -> int:
    OUT.mkdir(exist_ok=True)
    for name, fn in [("dgx-spark-vllm.json", spark_dashboard), ("node-exporter-full.json", node_full)]:
        (OUT / name).write_text(json.dumps(fn(), indent=1, ensure_ascii=False) + "\n")
        print("wrote", OUT / name)
    return 0


if __name__ == "__main__":
    sys.exit(main())
