#!/usr/bin/env python3
"""Periodic Spark analysis: stability and performance over a time window (docs/decisions.md S8).

Runs ON the Spark (cron, `make schedule`; on demand `make analyze`). Reads Prometheus on loopback, the nightly
benchmark history (spark-bench.py) and a few local facts (docker, nvidia-smi), then writes:
  $SPARK_REPORTS_DIR/<date>-<window>.md   report: verdict per check + concrete recommendations
  $SPARK_REPORTS_DIR/latest-<window>.md   symlink to the newest
  $SPARK_REPORTS_DIR/metrics/spark_analysis_<window>.prom   node_exporter textfile → alert SparkAnalysisFindings and
                                                           the Grafana home dashboard (one series per check)

    python3 -I analysis/spark-analyze.py [--window 24h|7d] [--stdout]

Stdlib only (python 3.12 on DGX OS). Thresholds are tuned to this box: GB10, 128 GB unified memory, one vLLM at
--gpu-memory-utilization 0.72, Qwen3.8-27B + DFlash2 (S4: ~23–37 tok/s single-stream decode).
"""

import argparse
import datetime as dt
import json
import os
import re
import statistics
import subprocess
import urllib.parse
import urllib.request
from pathlib import Path

PROM = os.environ.get("SPARK_PROMETHEUS", "http://127.0.0.1:9090")
OUT = Path(os.environ.get("SPARK_REPORTS_DIR", Path.home() / "spark-reports"))
INFERENCE_DIR = Path(os.environ.get("SPARK_INFERENCE_DIR", Path.home() / "spark/inference"))
GiB = 1024**3
KEEP_DAYS = 90
LOAD_TARGET = float(os.environ.get("SPARK_LOAD_TARGET", 100))  # aggregate generation goal, tok/s (Load section)

OK, INFO, WARN, FAIL = "ok", "info", "warn", "fail"
LEVEL = {OK: 0, INFO: 1, WARN: 2, FAIL: 3}  # spark_analysis_check value; the dashboard maps it back to a colour
ICON = {OK: "✅", INFO: "ℹ️", WARN: "⚠️", FAIL: "❌"}


class Report:
    def __init__(self, window: str):
        self.window = window
        self.rows: list[tuple[str, str, str, str]] = []  # section, check, status, detail
        self.recs: list[str] = []
        self.advice: dict[str, str] = {}  # check → recommendation, for warn/fail rows
        self.facts: list[tuple[str, str]] = []
        self.gauges: list[str] = []  # extra textfile lines (spark_load_*), one sample each
        self.appendix: list[str] = []  # extra markdown after Facts (hourly load table)

    def add(self, section, check, status, detail, rec=None):
        self.rows.append((section, check, status, detail))
        if rec and status in (WARN, FAIL):
            self.recs.append(f"**{check}** — {rec}")
            self.advice[check] = rec

    def count(self, status):
        return sum(1 for r in self.rows if r[2] == status)


# ── data sources ─────────────────────────────────────────────────────────────
def q(expr: str) -> list[tuple[dict, float]]:
    """Instant query → [(labels, value)]. Empty list when there is no data or Prometheus errors."""
    url = f"{PROM}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    try:
        with urllib.request.urlopen(url, timeout=30) as r:
            data = json.load(r)["data"]["result"]
    except Exception:
        return []
    out = []
    for x in data:
        try:
            v = float(x["value"][1])
        except (KeyError, ValueError):
            continue
        if v == v:  # drop NaN (empty histograms, 0/0 ratios)
            out.append((x["metric"], v))
    return out


def q1(expr: str) -> float | None:
    r = q(expr)
    return r[0][1] if r else None


def sh(*argv: str, timeout: int = 60) -> str:
    try:
        return subprocess.run(argv, capture_output=True, text=True, timeout=timeout).stdout
    except Exception:
        return ""


def gpu_kernel_errors(w: str) -> tuple[list[str] | None, int]:
    """Xid lines (deduplicated) and the count of other NVRM error lines in the kernel journal over the window.

    The user reads the journal via the adm group. ~10 s even during a 28k-lines/hour error storm.
    """
    since = {"24h": "-24h", "7d": "-7d"}.get(w, f"-{w}")
    try:
        p = subprocess.run(
            ["journalctl", "-k", "--since", since, "-o", "cat", "--no-pager", "-g", "NVRM"],
            capture_output=True,
            text=True,
            timeout=180,
        )
    except Exception:
        return None, 0
    if p.returncode not in (0, 1):  # 1 = no matches
        return None, 0
    xid, other = [], 0
    for ln in p.stdout.splitlines():
        m = re.search(r"Xid \(([^)]*)\): (\d+)", ln)
        if m:
            xid.append(f"Xid {m.group(2)}")
        elif re.search(r"bad register read|Assertion failed|requires reset|GSP", ln):
            other += 1
    return sorted(set(xid)), other


def num(cell: str) -> float | None:
    return float(cell) if cell else None


def fmt(v: float | None, spec: str = ".1f", unit: str = "") -> str:
    return "n/a" if v is None else f"{v:{spec}}{unit}"


# ── checks ───────────────────────────────────────────────────────────────────
def stability(r: Report, w: str):
    s = "Stability"
    restarts = [
        (m.get("name", "?"), v) for m, v in q(f'changes(container_start_time_seconds{{name=~"spark-.*"}}[{w}])')
    ]
    bad = [f"{n}×{int(v)}" for n, v in restarts if v > 0]
    r.add(
        s,
        "Container restarts",
        WARN if bad else OK,
        ", ".join(bad) or "none",
        "check `make inference-logs` around the restart time; repeated restarts of spark-llm usually mean OOM or a "
        "failed healthcheck during a long compile",
    )

    # A container hitting its own mem_limit also counts as a kernel OOM kill; the remainder is box-wide exhaustion.
    cont = [
        (m.get("name", "?"), v) for m, v in q(f'increase(container_oom_events_total{{name=~"spark-.*"}}[{w}]) > 0.5')
    ]
    kern = q1(f"increase(node_vmstat_oom_kill[{w}])") or 0
    n_cont = sum(round(v) for _, v in cont)
    box = max(0, round(kern) - n_cont)
    names = ", ".join(f"{n}×{round(v)}" for n, v in cont)
    r.add(
        s,
        "OOM kills",
        FAIL if box else WARN if cont else OK,
        f"over its own mem_limit: {names or 'none'}; box-wide: {box}",
        "box-wide: unified memory ran out — lower LLM_GPU_UTIL or --max-num-seqs, or find the stray process "
        "(`ps aux --sort=-rss | head`)"
        if box
        else f"raise mem_limit for {names} in monitoring/compose.yaml (it comes out of vLLM's headroom; keep it small)",
    )

    for m, v in q(
        f'avg_over_time(probe_success{{job="blackbox"}}[{w}]) and on (service) probe_success{{job="blackbox"}}'
    ):
        st = FAIL if v < 0.99 else WARN if v < 0.999 else OK
        r.add(
            s,
            f"Availability {m.get('service')}",
            st,
            f"{v * 100:.2f}%",
            "see InferenceEndpointDown in Prometheus alerts history for the outage windows",
        )

    for m, v in q(f"avg_over_time(up[{w}]) < 0.99 and on (job, instance) up"):
        r.add(
            s,
            f"Scrape target {m.get('job')}",
            WARN,
            f"up {v * 100:.1f}% of the time",
            "an exporter flapped; `make monitoring-logs S=<service>`",
        )

    mem = q1(f"min_over_time(node_memory_MemAvailable_bytes[{w}])")
    r.add(
        s,
        "Min available memory",
        OK if mem is None or mem >= 15 * GiB else FAIL if mem < 8 * GiB else WARN,
        fmt(mem and mem / GiB, ".1f", " GiB"),
        "headroom below plan (≥ 40 GB idle); find who grew with cAdvisor (container_memory_rss) before tuning vLLM",
    )

    swp = q1(f"increase(node_vmstat_pswpout[{w}])") or 0
    r.add(
        s,
        "Swap-out",
        WARN if swp > 10_000 else OK,
        f"{swp:,.0f} pages",
        "memory pressure: something besides vLLM is using memory, or utilization is too high",
    )

    # A faulted GB10 ("GPU requires reset" in nvidia-smi, e.g. after Xid 119) keeps serving from existing CUDA
    # contexts, but the exporter silently drops T.Limit, power and throttle series. Missing ≠ fine.
    gpu_up = q1('max(up{job="gpu"})')
    tlim_now = q1("count(nvidia_smi_temperature_gpu_tlimit)")
    r.add(
        s,
        "GPU telemetry",
        FAIL if gpu_up == 1 and tlim_now is None else OK if gpu_up == 1 else WARN,
        "complete"
        if gpu_up == 1 and tlim_now is not None
        else "T.Limit/power/throttle series missing — nvidia-smi likely shows 'GPU requires reset'"
        if gpu_up == 1
        else "gpu exporter down",
        "check `nvidia-smi -q` and the kernel log (GPU kernel errors below); recovery needs a reboot — software reset "
        "is refused on GB10; the running LLM keeps working but won't come back after a restart",
    )

    xid, regerr = gpu_kernel_errors(w)
    r.add(
        s,
        "GPU kernel errors",
        OK if xid is None or (not xid and not regerr) else FAIL if xid or regerr > 100 else WARN,
        "journal unreadable"
        if xid is None
        else f"{len(xid)} Xid, {regerr:,} other NVRM errors" + (f" — {'; '.join(xid[:2])}" if xid else ""),
        "Xid 119 (GSP timeout) followed by 'bad register read 0xbadf5600' means the GPU is faulted: capture "
        "`sudo nvidia-bug-report.sh`, apply updates, power off with a 30 s cold drain; NVIDIA case if it recurs",
    )

    therm = q1(
        f"sum(increase(nvidia_smi_clocks_event_reasons_counters_hw_thermal_slowdown_seconds[{w}]))"
        f" + sum(increase(nvidia_smi_clocks_event_reasons_counters_sw_thermal_slowdown_seconds[{w}]))"
    )
    brake = q1(f"sum(increase(nvidia_smi_clocks_event_reasons_counters_hw_power_brake_slowdown_seconds[{w}]))")
    tmax = q1(f"max_over_time(nvidia_smi_temperature_gpu[{w}])")
    tlim = q1(f"min_over_time(nvidia_smi_temperature_gpu_tlimit[{w}])")
    r.add(
        s,
        "GPU thermal throttling",
        WARN if (therm or 0) > 1 else OK,
        f"{fmt(therm, '.0f', ' s')} throttled, max {fmt(tmax, '.0f', ' °C')}, "
        f"closest to T.Limit {fmt(tlim, '.0f', ' °C')}",
        "improve airflow / lower ambient; the GB10 loses clocks (and tok/s) when throttling",
    )
    r.add(
        s,
        "GPU power brake",
        WARN if (brake or 0) > 1 else OK,
        fmt(brake, ".0f", " s"),
        "hardware power brake: check the power adapter and its outlet",
    )

    ce = q1(f"sum(increase(node_edac_correctable_errors_total[{w}]))")
    ue = q1(f"sum(increase(node_edac_uncorrectable_errors_total[{w}]))")
    r.add(
        s,
        "Memory ECC errors",
        FAIL if (ue or 0) > 0 else WARN if (ce or 0) > 0 else OK,
        f"correctable {fmt(ce, '.0f')}, uncorrectable {fmt(ue, '.0f')}",
        "run `ras-mc-ctl --summary`; contact NVIDIA support if they recur",
    )

    free = q1('node_filesystem_avail_bytes{mountpoint="/"} / node_filesystem_size_bytes{mountpoint="/"}')
    # Median of the last 7 daily deltas: a one-off model download is a step, not a trend (predict_linear
    # extrapolated a 1.4 TB download into "-58263 GiB in 30 days").
    avail = [q1(f'node_filesystem_avail_bytes{{mountpoint="/"}} offset {d}d') for d in range(8)]
    deltas = [a - b for a, b in zip(avail, avail[1:], strict=False) if a is not None and b is not None]
    full_in = avail[0] + 30 * statistics.median(deltas) if avail[0] is not None and deltas else None
    st = OK if free is None or free > 0.15 else WARN
    if full_in is not None and full_in < 0:
        st = WARN
    r.add(
        s,
        "Root disk",
        st,
        f"{fmt(free and free * 100, '.0f', '% free')}, 30-day projection "
        f"{fmt(full_in and full_in / GiB, '.0f', ' GiB')}",
        "prune unused images (see Housekeeping) and old HF revisions",
    )

    nvme = q1(f'max_over_time(node_hwmon_temp_celsius{{chip=~"nvme.*", sensor="temp1"}}[{w}])')
    r.add(s, "NVMe max temperature", WARN if (nvme or 0) > 70 else OK, fmt(nvme, ".0f", " °C"), "check airflow")

    fired = sorted({m["alertname"] for m, _ in q(f'count_over_time(ALERTS{{alertstate="firing"}}[{w}])')})
    r.add(
        s,
        "Alerts fired in window",
        WARN if fired else OK,
        ", ".join(fired) or "none",
        "review each in Prometheus (`make prom`, /alerts) and fix the cause or tune the rule",
    )

    logs = sh("docker", "logs", "--since", w, "spark-llm", timeout=120)
    pat = re.compile(r"\b(ERROR|CRITICAL)\b|Traceback|CUDA error|out of memory|NCCL error", re.I)
    hits = [ln for ln in logs.splitlines() if pat.search(ln)]
    sample = "; ".join(h.strip()[:140] for h in hits[:2])
    r.add(
        s,
        "spark-llm log errors",
        WARN if hits else OK,
        f"{len(hits)} lines" + (f" — e.g. {sample}" if hits else ""),
        "read `make inference-logs S=llm`; corrupted output after cache hits means the image lost vllm#55601 (S4)",
    )


def performance(r: Report, w: str):
    s = "Performance"
    reqs = q1(f"sum(increase(vllm:request_success_total[{w}]))") or 0
    gen = q1(f"sum(increase(vllm:generation_tokens_total[{w}]))") or 0
    prm = q1(f"sum(increase(vllm:prompt_tokens_total[{w}]))") or 0
    cached = q1(f"sum(increase(vllm:prompt_tokens_cached_total[{w}]))") or 0
    r.facts.append(
        (
            "Traffic",
            f"{reqs:,.0f} requests, {prm / 1e6:.2f} M prompt tokens "
            f"({cached / prm * 100 if prm else 0:.0f}% from prefix cache), {gen / 1e6:.2f} M generated",
        )
    )
    if reqs < 5:
        r.add(s, "Live traffic", INFO, f"only {reqs:.0f} requests — latency checks skipped; see the benchmark")
    else:

        def hq(metric, qn):
            return q1(f"histogram_quantile({qn}, sum by (le) (increase(vllm:{metric}_bucket[{w}])))")

        ttft50, ttft95 = hq("time_to_first_token_seconds", 0.5), hq("time_to_first_token_seconds", 0.95)
        r.add(
            s,
            "Time to first token",
            WARN if (ttft95 or 0) > 20 else OK,
            f"p50 {fmt(ttft50, '.2f', ' s')}, p95 {fmt(ttft95, '.2f', ' s')}",
            "long prompts without prefix-cache hits; check prompt sizes below and whether clients keep a stable prefix",
        )

        tpot50, tpot95 = (
            hq("request_time_per_output_token_seconds", 0.5),
            hq("request_time_per_output_token_seconds", 0.95),
        )
        d50 = 1 / tpot50 if tpot50 else None
        d05 = 1 / tpot95 if tpot95 else None
        r.add(
            s,
            "Decode speed per request",
            WARN if d50 is not None and d50 < 15 else OK,
            f"median {fmt(d50, '.1f', ' tok/s')}, slowest 5% {fmt(d05, '.1f', ' tok/s')}",
            "below the recipe's ~23–37 tok/s: look at throttling, concurrency and drafter acceptance",
        )

        qt95 = hq("request_queue_time_seconds", 0.95)
        r.add(
            s,
            "Queue time p95",
            WARN if (qt95 or 0) > 5 else OK,
            fmt(qt95, ".2f", " s"),
            "requests wait for a slot: more concurrent clients than --max-num-seqs (8)",
        )

        p99 = hq("request_prompt_tokens", 0.99)
        r.facts.append(("Prompt size p99 (histogram bucket)", "≤ " + fmt(p99, ",.0f", " tokens")))

    kv = q1(f"max_over_time(vllm:kv_cache_usage_perc[{w}])")
    pre = q1(f"sum(increase(vllm:num_preemptions_total[{w}]))") or 0
    r.add(
        s,
        "KV cache peak",
        WARN if (kv or 0) > 0.9 or pre > 0 else OK,
        f"{fmt(kv and kv * 100, '.0f', '%')}, {pre:.0f} preemptions",
        "the KV pool is too small for the load: cap client context, lower --max-num-seqs, or trade context for pool",
    )

    run_max = q1(f"max_over_time(vllm:num_requests_running[{w}])")
    wait_max = q1(f"max_over_time(vllm:num_requests_waiting[{w}])")
    rej = q1(f"sum(increase(vllm:admission_rejections_total[{w}]))") or 0
    sat = (run_max or 0) >= 8 and (wait_max or 0) > 0
    r.add(
        s,
        "Concurrency",
        WARN if sat or rej > 0 else OK,
        f"peak running {fmt(run_max, '.0f')}/8, peak waiting {fmt(wait_max, '.0f')}, rejected {rej:.0f}",
        "saturated at --max-num-seqs 8 while KV had room: try 12 and re-run the load test (inference/README step 9)"
        if (kv or 1) < 0.7
        else "saturated and KV is busy too: the box is at capacity for this workload",
    )

    accepted = f"sum(increase(vllm:spec_decode_num_accepted_tokens_total[{w}]))"
    acc = q1(f"{accepted} / sum(increase(vllm:spec_decode_num_draft_tokens_total[{w}]))")
    alen = q1(f"1 + {accepted} / sum(increase(vllm:spec_decode_num_drafts_total[{w}]))")
    r.add(
        s,
        "DFlash2 drafter",
        WARN if acc is not None and acc < 0.3 else OK,
        f"acceptance {fmt(acc and acc * 100, '.0f', '%')}, {fmt(alen, '.2f')} tokens per step",
        "low acceptance for this traffic: benchmark num_speculative_tokens 5 vs 7 (S4)",
    )

    hit = q1(f"sum(increase(vllm:prefix_cache_hits_total[{w}])) / sum(increase(vllm:prefix_cache_queries_total[{w}]))")
    r.add(
        s,
        "Prefix cache hit rate",
        INFO if hit is not None and hit < 0.3 and reqs >= 5 else OK,
        fmt(hit and hit * 100, ".0f", "%"),
        "agents normally hit > 50%; low rates mean clients rewrite early context (timestamps in system prompts)",
    )

    util = q1(f"avg_over_time(nvidia_smi_utilization_gpu_ratio[{w}])")
    pw = q1(f"avg_over_time(nvidia_smi_power_draw_watts[{w}])")
    r.facts.append(("GPU average", f"utilization {fmt(util and util * 100, '.0f', '%')}, power {fmt(pw, '.0f', ' W')}"))


def qr(expr: str, start: float, end: float, step: int) -> dict[int, float]:
    """Range query → {unix minute: value} for a single-series expression. Empty dict on no data or error."""
    url = f"{PROM}/api/v1/query_range?" + urllib.parse.urlencode(
        {"query": expr, "start": f"{start:.0f}", "end": f"{end:.0f}", "step": step}
    )
    try:
        with urllib.request.urlopen(url, timeout=120) as resp:
            res = json.load(resp)["data"]["result"]
    except Exception:
        return {}
    out = {}
    for t, v in res[0]["values"] if res else []:
        x = float(v)
        if x == x:
            out[int(float(t))] = x
    return out


def load(r: Report, w: str):
    """Where the generation rate goes, minute by minute: idle, stalled behind a prefill, or flowing at the decode
    ceiling. Method and numbers: research_notes/2026-12-19-load-ceiling.md.

    - Stalled = an engine step takes > 0.5 s. A step with a long-context prefill chunk takes ~1 s; a pure decode step
      at 4 streams × ~130k context takes ~0.22 s. Step rate comes from the iteration histogram's count.
    - T1–T15 in the advice are the client tasks in docs/client-tuning.md.
    - Cold prefill = a minute in which ≥ 20k prompt tokens were computed (not served from the prefix cache). vLLM counts
      them when the prefill finishes, so one event ≈ one request. Eviction-caused when KV was ≥ 85 % in the 30 min
      before; otherwise the prefix broke on the client side (or the session is new).
    - Decode ceiling: step_ms ≈ a + b·(KV tokens in flight), fitted on flowing minutes. Each step reads the weights
      once (a) and every running token's KV (b), so long contexts cap tok/s no matter how many streams run. Flowing
      minutes still carry each turn's small tail prefill (~6k tokens/min on 2026-12-19; agent traffic never has a
      prefill-free minute), so this is the operating ceiling for agent turns, not a pure-decode roofline.
    """
    s = "Load"
    secs = {"24h": 86400, "7d": 7 * 86400}[w]
    end = dt.datetime.now().timestamp()
    start, step = end - secs, 60  # 7d at 1 min = 10,080 points, under Prometheus' 11,000 limit
    comp_expr = 'sum(rate(vllm:prompt_tokens_by_source_total{source="local_compute"}[1m]))'
    if q1("count(vllm:prompt_tokens_by_source_total)") is None:  # images without the by-source counter
        comp_expr = "sum(rate(vllm:prompt_tokens_total[1m])) - sum(rate(vllm:prompt_tokens_cached_total[1m]))"
    ser = {
        k: qr(e, start, end, step)
        for k, e in {
            "run": "sum(avg_over_time(vllm:num_requests_running[1m]))",
            "gen": "sum(rate(vllm:generation_tokens_total[1m]))",
            "steps": "sum(rate(vllm:iteration_tokens_total_count[1m]))",
            "comp": comp_expr,
            "kv": "max(max_over_time(vllm:kv_cache_usage_perc[1m]))",
        }.items()
    }
    pool = next(
        (float(m["kv_cache_size_tokens"]) for m, _ in q("vllm:cache_config_info") if "kv_cache_size_tokens" in m), None
    )
    busy = [t for t, v in ser["run"].items() if v >= 0.5 and t in ser["gen"]]
    if len(busy) < 30:
        r.add(s, "Generation vs target", INFO, f"only {len(busy)} busy minutes — load analysis skipped")
        return
    gen = ser["gen"]
    stall = [t for t in busy if ser["steps"].get(t, 99) < 2]
    flow = [t for t in busy if ser["steps"].get(t, 99) >= 2]
    busy_set, stall_set = set(busy), set(stall)

    def mean(ts, k="gen"):
        xs = [ser[k][t] for t in ts if t in ser[k]]
        return statistics.mean(xs) if xs else None

    g_busy, g_stall, g_flow = mean(busy), mean(stall), mean(flow)
    gq = statistics.quantiles([gen[t] for t in busy], n=10)
    near = sum(gen[t] >= 0.8 * LOAD_TARGET for t in busy) / len(busy)
    total_min = len(ser["run"]) or 1
    r.add(
        s,
        "Generation vs target",
        WARN if g_busy < 0.7 * LOAD_TARGET else OK,
        f"busy {len(busy) / total_min:.0%} of the time; while busy mean {g_busy:.0f} tok/s, p10/p50/p90 "
        f"{gq[0]:.0f}/{gq[4]:.0f}/{gq[8]:.0f}, ≥ {0.8 * LOAD_TARGET:.0f} tok/s {near:.0%} of busy minutes "
        f"(target {LOAD_TARGET:.0f})",
        "see the three Load rows below: the biggest loss is the one to fix first",
    )

    st_share = len(stall) / len(busy)
    lost = (g_flow - g_stall) * st_share if g_flow is not None and g_stall is not None else 0
    r.add(
        s,
        "Prefill stalls",
        WARN if st_share > 0.10 else OK,
        f"{st_share:.0%} of busy minutes at {fmt(g_stall, '.0f')} tok/s, against {fmt(g_flow, '.0f')} tok/s flowing; "
        f"costs {lost:.0f} tok/s of the busy mean",
        "cold prefills stall every stream (compute-bound, ~1 s per step at long context). Chunk size only moves the "
        "delay around; the fix is fewer recomputed tokens (next row)",
    )

    comp = ser["comp"]
    all_comp = sum(comp.values()) * step
    ev = [(t, v * step) for t, v in comp.items() if v * step >= 20_000]
    evict = [(t, c) for t, c in ev if max((ser["kv"].get(t - 60 * i, 0) for i in range(1, 31)), default=0) >= 0.85]
    ev_tok, evict_tok = sum(c for _, c in ev), sum(c for _, c in evict)
    sizes = sorted(c for _, c in ev)
    r.add(
        s,
        "Cold prefills",
        WARN if ev_tok > 0.25 * all_comp and len(ev) > secs / 86400 * 20 else OK,
        f"{len(ev)} events ≥ 20k tokens, {ev_tok / 1e6:.1f} M of {all_comp / 1e6:.1f} M computed prompt tokens "
        f"(median event {statistics.median(sizes) / 1e3 if sizes else 0:.0f}k); after KV ≥ 85 %: {len(evict)} "
        f"events, {evict_tok / 1e6:.1f} M → "
        + ("mostly eviction" if evict_tok > ev_tok / 2 else "mostly client prefix breaks or new sessions"),
        "eviction: cap live sessions by token budget (client T1/T2). Prefix breaks: keep system prompt, tools and "
        "reasoning_effort constant and history append-only (T4–T8), log cached_tokens per turn (T13) to find the "
        "breaking client; compact before ~128k (T3)"
        if evict_tok > ev_tok / 2
        else "the KV pool had room, so the client changed the prefix or started a new long context: log cached_tokens "
        "per turn (client T13) to find which role breaks it, then fix T4–T8; compact before ~128k (T3)",
    )

    pts = [
        (ser["kv"][t] * pool / 1e3, 1000 / ser["steps"][t])
        for t in flow
        if pool and t in ser["kv"] and ser["steps"].get(t)
    ]
    run_flow = mean(flow, "run") or 0
    alen = q1(
        f"1 + sum(increase(vllm:spec_decode_num_accepted_tokens_total[{w}]))"
        f" / sum(increase(vllm:spec_decode_num_drafts_total[{w}]))"
    )
    if len(pts) >= 30 and alen and run_flow:
        mx, my = statistics.mean(p[0] for p in pts), statistics.mean(p[1] for p in pts)
        var = sum((x - mx) ** 2 for x, _ in pts)
        b = sum((x - mx) * (y - my) for x, y in pts) / var if var else 0
        a = my - b * mx
        ctx = mx / run_flow  # k tokens per running stream

        def ceiling(n, c):
            return n * alen * 1000 / (a + b * n * c)

        def ctx_for_target(n):
            c = (n * alen * 1000 / LOAD_TARGET - a) / (b * n) if b > 0 else None
            return f"≤ {c:.0f}k" if c and c > 0 else "not reachable"

        r.add(
            s,
            "Decode ceiling",
            INFO,
            f"step ≈ {a:.0f} ms + {b:.3f} ms per 1k KV tokens in flight; now {run_flow:.1f} streams × {ctx:.0f}k "
            f"context × {alen:.2f} tokens/step → {ceiling(run_flow, ctx):.0f} tok/s at best. For {LOAD_TARGET:.0f} "
            f"tok/s: context per stream {ctx_for_target(4)} at 4 streams, {ctx_for_target(6)} at 6, "
            f"{ctx_for_target(8)} at 8",
        )
        r.facts.append(
            (
                "Gap to target (busy mean)",
                f"{LOAD_TARGET:.0f} → {g_flow:.0f} decode ceiling at today's streams and context "
                f"(−{LOAD_TARGET - g_flow:.0f}) → {g_busy:.0f} after prefill stalls (−{lost:.0f})",
            )
        )
        r.gauges += [
            f'spark_load_decode_step_seconds{{window="{w}",part="fixed"}} {a / 1000:.4f}',
            f'spark_load_decode_step_seconds{{window="{w}",part="per_1k_kv_tokens"}} {b / 1000:.6f}',
            f'spark_load_context_per_stream_tokens{{window="{w}"}} {ctx * 1000:.0f}',
        ]

    if w == "24h":
        hours: dict[int, list[int]] = {}
        for t in ser["run"]:
            hours.setdefault(t - t % 3600, []).append(t)
        r.appendix += [
            "## Load by hour",
            "",
            "| Hour | Busy | Gen tok/s (busy) | Stalled | Cold prefill | KV peak |",
            "|---|---|---|---|---|---|",
        ]
        for h, ts in sorted(hours.items()):
            b = [t for t in ts if t in busy_set]
            cold = sum(c for t, c in ev if h <= t < h + 3600)
            r.appendix.append(
                f"| {dt.datetime.fromtimestamp(h):%d %H}:00 | {len(b) / len(ts):.0%} | {fmt(mean(b), '.0f')} | "
                f"{sum(t in stall_set for t in b) / len(b) if b else 0:.0%} | {cold / 1e6:.2f} M | "
                f"{max((ser['kv'].get(t, 0) for t in ts), default=0):.0%} |"
            )
        r.appendix.append("")

    pos = sorted(
        (int(m.get("position", -1)), v)
        for m, v in q(f"sum by (position) (increase(vllm:spec_decode_num_accepted_tokens_per_pos_total[{w}]))")
    )
    drafts = q1(f"sum(increase(vllm:spec_decode_num_drafts_total[{w}]))")
    if pos and drafts:
        r.facts.append(("Drafter acceptance by position", " / ".join(f"{v / drafts * 100:.0f}%" for _, v in pos)))
    r.gauges += [
        f'spark_load_generation_tokens_per_second{{window="{w}",state="busy"}} {g_busy:.2f}',
        f'spark_load_generation_tokens_per_second{{window="{w}",state="flowing"}} {g_flow or 0:.2f}',
        f'spark_load_generation_tokens_per_second{{window="{w}",state="stalled"}} {g_stall or 0:.2f}',
        f'spark_load_share{{window="{w}",state="busy"}} {len(busy) / total_min:.4f}',
        f'spark_load_share{{window="{w}",state="stalled"}} {st_share:.4f}',
        f'spark_load_cold_prefill_tokens{{window="{w}",cause="eviction"}} {evict_tok:.0f}',
        f'spark_load_cold_prefill_tokens{{window="{w}",cause="other"}} {ev_tok - evict_tok:.0f}',
    ]


def benchmark(r: Report):
    s = "Benchmark"
    csv = OUT / "bench.csv"
    if not csv.exists():
        r.add(s, "Nightly benchmark", WARN, "no history yet", "run `make bench` once and check `make schedule`")
        return
    rows = [ln.split(",") for ln in csv.read_text().splitlines()[1:] if ln.count(",") >= 7]
    by_case: dict[str, list[list[str]]] = {}
    for x in rows:
        by_case.setdefault(x[1], []).append(x)
    for case, xs in sorted(by_case.items()):
        last = xs[-1]
        if last[7] != "ok":
            r.add(s, f"bench {case}", WARN, f"last run {last[0]}: {last[7]}", "see ~/spark-reports/cron.log")
            continue
        dec = float(last[4]) if last[4] else None
        hist = [float(x[4]) for x in xs[-15:-1] if x[7] == "ok" and x[4]]
        med = statistics.median(hist) if hist else None
        st = WARN if dec and med and dec < 0.85 * med else OK
        detail = (
            f"{last[0][:10]}: decode {fmt(dec, '.1f', ' tok/s')}, "
            f"prefill {fmt(num(last[3]), ',.0f', ' tok/s')}, "
            f"TTFT {fmt(num(last[2]), '.2f', ' s')}; 14-run median decode {fmt(med, '.1f', ' tok/s')}"
        )
        r.add(
            s,
            f"bench {case}",
            st,
            detail,
            "throughput regressed against its own history: compare with throttling above and any image/driver change",
        )


def housekeeping(r: Report):
    s = "Housekeeping"
    used = set(sh("docker", "ps", "-a", "--format", "{{.Image}}").split())
    unused = []
    for ln in sh("docker", "images", "--format", "{{.Repository}}:{{.Tag}}\t{{.Size}}").splitlines():
        img, _, size = ln.partition("\t")
        if img not in used and not img.endswith(":<none>"):
            unused.append(f"{img} ({size})")
    r.add(s, "Unused images", INFO if unused else OK, ", ".join(unused) or "none", None)
    if unused:
        r.recs.append(
            "**Unused images** — reclaim disk: `docker image rm " + " ".join(u.split(" ")[0] for u in unused) + "`"
        )

    env = {}
    p = INFERENCE_DIR / ".env"
    if p.exists():
        for ln in p.read_text().splitlines():
            if "=" in ln and not ln.startswith("#"):
                k, v = ln.split("=", 1)
                env[k] = v
    ip = env.get("SPARK_BIND_IP", "127.0.0.1")
    try:
        with urllib.request.urlopen(f"http://{ip}:8000/version", timeout=5) as resp:
            r.facts.append(("vLLM", json.load(resp).get("version", "?")))
    except Exception:
        r.facts.append(("vLLM", "unreachable"))
    r.facts.append(("LLM image", sh("docker", "inspect", "-f", "{{.Config.Image}}", "spark-llm").strip() or "?"))
    drv = sh("nvidia-smi", "--query-gpu=driver_version", "--format=csv,noheader").strip()
    r.facts.append(("Driver / kernel", f"{drv or '?'} / {os.uname().release}"))


# ── output ───────────────────────────────────────────────────────────────────
def render(r: Report) -> str:
    now = dt.datetime.now().astimezone()
    n = {k: r.count(k) for k in (FAIL, WARN, INFO, OK)}
    head = FAIL if n[FAIL] else WARN if n[WARN] else OK
    out = [
        f"# Spark analysis — last {r.window} — {now:%Y-%m-%d %H:%M %Z}",
        "",
        f"**{ICON[head]} {n[FAIL]} failing, {n[WARN]} warnings, {n[INFO]} notes, {n[OK]} passing.**",
        "",
    ]
    if r.recs:
        out += ["## Recommendations", ""] + [f"{i}. {x}" for i, x in enumerate(r.recs, 1)] + [""]
    section = None
    for sec, check, st, detail in r.rows:
        if sec != section:
            out += ["", f"## {sec}", "", "| | Check | Result |", "|---|---|---|"]
            section = sec
        out.append(f"| {ICON[st]} | {check} | {detail.replace('|', '/')} |")
    out += ["", "## Facts", ""] + [f"- **{k}:** {v}" for k, v in r.facts] + [""]
    out += r.appendix
    return "\n".join(out)


def label(v: str) -> str:
    """Prometheus text-format label value: escaped, one line, bounded."""
    v = " ".join(v.split())[:300]
    return v.replace("\\", "\\\\").replace('"', '\\"')


def metrics(r: Report) -> str:
    w = r.window
    m = [
        "# HELP spark_analysis_last_run_timestamp_seconds When analysis/spark-analyze.py last finished.",
        "# TYPE spark_analysis_last_run_timestamp_seconds gauge",
        f'spark_analysis_last_run_timestamp_seconds{{window="{w}"}} {dt.datetime.now().timestamp():.0f}',
        "# HELP spark_analysis_findings Checks per status in the latest analysis.",
        "# TYPE spark_analysis_findings gauge",
    ] + [f'spark_analysis_findings{{window="{w}",severity="{k}"}} {r.count(k)}' for k in (FAIL, WARN, INFO, OK)]
    m += [
        "# HELP spark_analysis_check Latest result per check: 0 ok, 1 info, 2 warn, 3 fail (labels carry the text).",
        "# TYPE spark_analysis_check gauge",
    ]
    for i, (sec, check, st, detail) in enumerate(r.rows):
        m.append(
            f'spark_analysis_check{{window="{w}",order="{i:02d}",section="{label(sec)}",check="{label(check)}",'
            f'result="{label(detail)}",advice="{label(r.advice.get(check, ""))}"}} {LEVEL[st]}'
        )
    if r.gauges:
        m += [
            "# HELP spark_load_generation_tokens_per_second Mean generation per minute state (Load section).",
            "# TYPE spark_load_generation_tokens_per_second gauge",
            "# HELP spark_load_share Share of minutes: busy of all, stalled of busy.",
            "# TYPE spark_load_share gauge",
            "# HELP spark_load_cold_prefill_tokens Prompt tokens recomputed in cold prefills of 20k tokens or more.",
            "# TYPE spark_load_cold_prefill_tokens gauge",
            "# HELP spark_load_decode_step_seconds Fitted decode step time: fixed part and per 1k KV tokens in flight.",
            "# TYPE spark_load_decode_step_seconds gauge",
            "# HELP spark_load_context_per_stream_tokens Mean KV tokens per running stream while flowing.",
            "# TYPE spark_load_context_per_stream_tokens gauge",
        ] + r.gauges
    return "\n".join(m) + "\n"


def write_atomic(path: Path, text: str):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text)
    tmp.replace(path)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--window", default="24h", choices=["24h", "7d"])
    ap.add_argument("--stdout", action="store_true", help="print the report instead of writing files")
    a = ap.parse_args()

    r = Report(a.window)
    stability(r, a.window)
    performance(r, a.window)
    load(r, a.window)
    benchmark(r)
    housekeeping(r)
    text = render(r)
    if a.stdout:
        print(text)
        return

    (OUT / "metrics").mkdir(parents=True, exist_ok=True)
    name = OUT / f"{dt.date.today()}-{a.window}.md"
    name.write_text(text)
    link = OUT / f"latest-{a.window}.md"
    link.unlink(missing_ok=True)
    link.symlink_to(name.name)
    write_atomic(OUT / "metrics" / f"spark_analysis_{a.window}.prom", metrics(r))

    cutoff = dt.date.today() - dt.timedelta(days=KEEP_DAYS)
    for f in OUT.glob("20*-*.md"):
        try:
            if dt.date.fromisoformat(f.name[:10]) < cutoff:
                f.unlink()
        except ValueError:
            pass
    log = OUT / "cron.log"
    if log.exists() and log.stat().st_size > 5_000_000:
        write_atomic(log, log.read_text()[-1_000_000:])
    print(f"{name}: {r.count(FAIL)} fail, {r.count(WARN)} warn")


if __name__ == "__main__":
    main()
