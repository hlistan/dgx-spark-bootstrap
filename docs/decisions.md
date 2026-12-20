# Spark decisions

S-numbered, box-wide. Newest facts win; superseded text is edited, not appended.

## S1 — One self-contained repo is the source of truth for the box (2026-11-02)

Everything that runs on the Spark is defined here; the box is changed only via `make deploy` (rsync `--delete` into
`~/spark`) and `make <stack>-up`. The repo doesn't know its clients: they read `inventory.env` and hold the API key.
Values that identify one installation (addresses, host name, SSH alias) live in `inventory.env`, which is
gitignored; the repo tracks `inventory.env.example` and templates, and `make lint` rejects site values in tracked
files (2026-11-18). Runtime names are neutral (`spark-inference` project, `spark-*` containers, model `qwen3.8-27b`), so the box can
serve any client without renaming.

## S2 — Monitoring: Prometheus + Grafana, nvidia_gpu_exporter instead of DCGM (2026-11-02)

Adopted the pattern the DGX Spark community converged on (NVIDIA developer forum "Hardware + vLLM metrics
dashboard", RodriMora/dgx-spark-grafana-dashboard, galaxy-io/sparktop, the vLLM DGX Spark blog): Prometheus scraping
node_exporter, a GPU exporter and vLLM's native `/metrics`, Grafana on top. Added cAdvisor (per-container memory
matters on unified memory) and blackbox (liveness from outside the process).

GPU exporter: `utkuozdemir/nvidia_gpu_exporter`, not `dcgm-exporter`. On GB10 DCGM is reported to fail enumeration
on some DGX OS builds, the NGC tags we tried don't resolve, and on unified memory neither DCGM nor NVML has
framebuffer memory to report. nvidia_gpu_exporter was verified on this box: temperature, T.Limit, power, clocks and
all throttle-reason counters. Unified memory is watched via node_exporter `MemAvailable`.

Rejected: sparktop (TUI only, no history or alerts — fine as an ad-hoc tool, it can scrape these same exporters);
NVIDIA DGX Dashboard alone (no history, no alerts; it stays available on 127.0.0.1:11000).

Versions pinned to releases ≥ 2 weeks old; the dashboards are vendored at a pinned SHA/revision by a script, so
updates are reviewable diffs.

## S3 — Firewall unit covers all LAN-facing service ports, for a list of hosts (2026-11-02)

`spark-firewall`: DOCKER-USER for Docker-published ports (8000, which bypasses ufw/INPUT), INPUT for host-network
Grafana (3000), any number of allowed IPs. Kept ready, not installed (S6). Independently of it, exporters and
Prometheus bind 127.0.0.1, and Grafana requires a login.

## S4 — LLM: `nvidia/Qwen3.8-27B-NVFP4` + DFlash2 on NGC vLLM 26.10 (2026-10-28)

NVIDIA's validated Spark recipe (local-ai-inference-recipes, 2026-10-19): NVFP4 weights, fp8 KV cache, DFlash2
drafter with 7 speculative tokens (k=4 and k=10 measured ~17 % slower for chat here), 8 sequences, GPU util 0.60
(0.70+ hung nodes during startup autotune). Context 256k instead of the recipe's 128k (2026-11-02, S5): native for
Qwen3.8, no YaRN, and the KV pool at 0.60 holds it (the forum measured ~778k fp8 KV tokens at 0.45). Measured 37 tok/s decode on agent prompts, 23–24 tok/s on
prose; tool calls via `qwen3_xml`, reasoning parser `qwen3`. Prefix caching with a speculative drafter is safe only on
images carrying vllm#55601 (NGC 26.10.pre1; upstream from v0.32.0) — without it cache hits return corrupted text
(vllm#60174), so `LLM_IMAGE` stays on the recipe's tag. Video input is disabled (`--limit-mm-per-prompt video 0`):
this build predates the 0.31.0 fixes for GHSA-vxqj-p4gw-9h4c / GHSA-894j-wg8m-63h8.

**2026-12-11: image → NGC vLLM 26.11 (`26.11-py3`, vLLM 0.33.0, built 2026-11-13).** 26.10.pre1 (0.31.0 dev) is
open to CVE-2026-115912 and -115915, fixed in 0.32.0. 0.33 carries vllm#55601, so prefix caching with the drafter
stays safe. The recipe's flags, config keys, DFlash method and parsers were checked against the image before the
switch; the command is unchanged. Video stays off. Rollback: `LLM_IMAGE=nvcr.io/nvidia/vllm:26.10.pre1-py3` in
`~/spark/inference/.env`, then `make inference-up`.

**2026-12-18: GPU util 0.60 → 0.72, `--long-prefill-token-threshold 832`.** Three days of Prometheus data showed
two modes. With the working set inside the 926k-token pool: prefix-cache hits 93–97 %, 45–76 tok/s generated,
TTFT 4–10 s. With 5–6 live agent sessions (prompt median ~99k, p90 ~188k tokens) the pool overflowed (KV 85–98 %):
idle sessions lost their prefix, and on this hybrid model a lost tail checkpoint means a full re-prefill (align
mode keeps the GDN state only at the prompt end). Hits fell to 15–60 %, the GPU recomputed ~800 tok/s of prompt,
every step became a 2048-token prefill chunk (ITL ~1.5 s), and generation fell to 13–17 tok/s with TTFT 130–170 s.
Fixes: a ~40 % bigger KV pool (0.72, +~15 GiB; ~40 GiB was idle; lint now allows ≤ 0.75), and long prefills capped at
half a hybrid block per step while others decode; `--enable-prompt-tokens-details` lets clients see per-request
cached tokens. Rejected for now: CPU KV offload (`--kv-offloading-size`; on
unified memory it is the same LPDDR5x, so it only adds copies, and hybrid + DFlash on 0.33 is unvalidated) and
raising `--max-num-batched-tokens` (slower on GB10). The rest is client-side: a live-session cap, earlier compaction
and a stable prompt prefix (`docs/client-tuning.md`). Rollback: `LLM_GPU_UTIL=0.60` in
`~/spark/inference/.env`; if startup stalls in autotune for > 20 min, that is the first suspect. Alert
`VllmPrefixCacheThrash` watches for a recurrence.

**2026-12-20: `--prefix-cache-retention-interval 16640`; draft schedule as an opt-in.** After the 12-18 change
eviction stopped (0 of 233 cold prefills followed KV ≥ 85 %), but cold prefills of 20k–250k tokens were still 76 % of
all computed prompt tokens: prefix breaks on the client and new long contexts. While one runs (29–32 % of busy
minutes) every stream drops from ~58 to ~9 tok/s. With the default interval 0 the hybrid cache keeps the GDN state
only at the prompt tail and at shared-prefix junctions, so a change at any depth recomputes the whole prompt. The
interval keeps one more state every 10 blocks, so the recompute starts at most 16,640 tokens before the change:
a change at 90 % depth of a 150k prompt costs ~15–32k tokens instead of 150k, a change in the system prompt still
costs all of it. The
option, its `> 0` branch for Mamba groups (`reachable_block_mask`) and the CLI flag were read in the 26.11 image;
`make lint` checks that the value is a multiple of the 1664-token block. Cost: about one block per 16.6k cached tokens
(~10 % of the pool), so watch KV peak and `VllmPrefixCacheThrash`. Not validated upstream together with DFlash:
after the restart check tool calls and output on a cache hit (the vllm#60174 symptoms in `inference/README.md`).
Judge it over 2–3 days at similar traffic on the report's Load section: stalled share (30 % before), busy mean
(43–44 tok/s) and computed prompt tokens per day. It does nothing for new sessions, compactions and changes near the
top of the prompt, so cold prefills ≥ 20k that remain are those. Rollback: `LLM_PREFIX_RETENTION=0` in `~/spark/inference/.env`, then `make inference-up`.

The same change adds `LLM_DRAFT_SCHEDULE` (unset = the static k=7 command, byte for byte) for experiment E1, draft
length by batch size: `[[1,1,7],[2,3,5],[4,8,3]]`. DFlash2 accepts 79 / 58 / 42 / 30 / 22 / 16 / 12 % by position,
so at 4+ streams the last positions mostly cost verify compute. Supported for `dflash` on the V2 Model Runner in this
image (`_maybe_disable_dynamic_sd_for_v1`, startup log "Using V2 Model Runner"); lossless, since rejection sampling
is unchanged. Not enabled: one server change at a time, A-B-B-A, and the retention interval goes first. Queue after
it: E1, then block verification (E2), then MTP k=3 as a separate arm. Checked and rejected for throughput:
bigger chunks, `--prefill-schedule-interval`, `--prefix-match-unit`, `--enable-mamba-shared-prefix-checkpoint` (needs
MTP/EAGLE), CPU KV offload, util above 0.75 while eviction stays away. The decode ceiling is a client matter: 4
streams at ~135k context top out near 58 tok/s (step ≈ 135 ms + 0.21 ms per 1k KV tokens in flight), and ~100 tok/s
needs 6 streams at ≤ 64k or 8 at ≤ 90k. The client side of all this is `docs/client-tuning.md`.

## S5 — Coding only: one model, no voice, no fallback (2026-11-02)

The box serves coding clients only. Removed: the voice stack (Qwen3-ASR-1.7B, Chatterbox TTS behind the Caddy
`tts-gate`, the faster-whisper fallback; ports 8001/8002/8011) and the Qwen3.6-35B-A3B LLM fallback. The memory
they held (~13–16 GB) went into context (S4).

Model: kept Qwen3.8-27B NVFP4 + DFlash2 (S4), the community's quality pick for one Spark (NVIDIA forum and write-ups,
Aug–Oct 2026). Rejected: Qwen3-Coder-Next 80B-A3B NVFP4: about 2–3x faster (60–85 tok/s) but clearly weaker on
agentic coding (vendor SWE-bench Pro ≈ 44 vs ≈ 62). Qwen3.8-Flash-Next 125B-A6B: its NVFP4 checkpoint is
~122 GiB and runs on one Spark only with community vLLM patches (long boots, prefix-cache errors without them).
Revisit if Flash-Next gets a stock single-Spark recipe.

## S6 — Exposure: LAN bind + API key; firewall optional (2026-10-29)

The LAN is trusted (decision 2026-10-29): the LLM binds only to the Spark's LAN IP and requires an API key. The key reaches
vLLM as `VLLM_API_KEY` in the container environment, not as `--api-key`, so it does not show in the process list (2026-11-18).
vLLM's key covers only `/v1`, so `--allowed-origins '[]'` keeps browsers on allowed hosts from reading
unauthenticated endpoints (GHSA-vvpg-rrww-wpmh). Traffic is plain HTTP; acceptable on a home/office LAN. Install `spark-firewall` (S3) if untrusted hosts join; move to
Tailscale (WireGuard, ACL tags) if clients leave the LAN or the network is shared. Both IPs are DHCP reservations.

## S7 — Static quality gates before every commit and deploy (2026-11-02)

`make lint` (`scripts/lint.sh`) runs shellcheck, ruff (with the bandit `S` security rules) and `ruff format`,
yamllint, `docker compose config` for both stacks (with the `.env.example` values), `promtool check config` and
`promtool test rules` (`monitoring/prometheus/tests/`) using the box's own Prometheus image, gitleaks for secrets, and
`scripts/lint-policy.py`, which knows this repo's rules: ports bind only to the LAN IP or loopback, vLLM keeps
its API key (in the environment, not on the command line) and `--allowed-origins '[]'`, images are pinned, GPU util ≤ 0.75, monitoring has memory caps and log
rotation, and `inventory.env` matches what is actually served (model, context, URL, Prometheus targets).
Tools are pinned and fetched on demand (uvx, Docker), so the result doesn't depend on the workstation.
`make deploy` depends on `make lint`; `make hooks` adds it as a pre-commit hook. Since the repo became public
(2026-11-18) GitHub Actions runs the same `make lint` on every push and pull request, with `inventory.env.example`
standing in for the site inventory; gitleaks also scans the whole git history. Actions are pinned to commit SHAs
and run with a read-only token; Dependabot proposes updates for Actions and the monitoring images after a 14-day
cooldown (S2); CI also fails a pull request whose monitoring image was built less than 14 days ago
(`make image-age`), because the cooldown does not hold for every registry. Not included: image CVE scanning (the LLM image is NVIDIA's dev build, pinned on purpose by S4).

## S8 — Periodic analysis and benchmark on the box (2026-11-02)

Prometheus alerts catch acute failures. Slow drift needs a look over hours and days, so the Spark analyses itself on
a schedule from the SSH user's crontab (`make schedule`; no sudo, runs while the workstation sleeps):
- 03:30 daily, `analysis/spark-bench.py`: fixed workloads (single-stream decode, ~32k-token context, 4 parallel
  streams), with greedy decoding, `ignore_eos`, thinking off and a nonce against the prefix cache. It waits for an
  idle server so it never competes with users. History goes to `~/spark-reports/bench.csv`.
- 06:15 daily / 06:45 Mondays, `analysis/spark-analyze.py --window 24h|7d`: about 25 stability and performance checks
  from Prometheus, logs and docker. Each gets a verdict and a concrete recommendation, written to
  `~/spark-reports/<date>-<window>.md` (`make report`). Reports are kept for 90 days.
Both publish results through node_exporter's textfile collector (the metrics folder is bind-mounted, because the
exporter runs as `nobody`). Alerts then fire on a benchmark more than 15 % below its 14-day median, on failing
checks, on a failed benchmark, and on a schedule that stopped (> 26 h). Results are not pushed anywhere
(2026-11-03, user's choice): the Grafana home dashboard **DGX Spark — health** shows alerts, every check of the
latest report with its recommendation, and the benchmark trend. Baseline 2026-11-02: decode 43.5 tok/s,
32k context 2.3k tok/s prefill / 44 tok/s decode, 4 streams 135 tok/s total.
