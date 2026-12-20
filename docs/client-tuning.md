# Client tuning: what a coding-agent client must do to get the Spark's full speed

For whoever maintains the agent client that talks to this box. The server is tuned as far as measurements support
(S4 in [decisions.md](decisions.md)); what is left is decided by how the client sends requests. Numbers are from this
box, 2026-12-18 to 12-20. Task IDs T1–T14 are the ones the daily report and `daily-review.md` refer to; T15 and
H1–H4 are new here.

## Why the client decides

Busy generation averages 43–44 tok/s against a goal of ~100. Two losses stack, and both are set by the client:

| Loss | Measured | Cause | Client lever |
|---|---|---|---|
| Prefill stalls | 29–32 % of busy minutes at ~9 tok/s for **every** stream | A cold prefill of 20k–250k tokens is running (~1k tok/s at long context). 76 % of all computed prompt tokens are such prefills; none follow eviction since 12-18 | Stop breaking the prefix (T4–T8), find the breaks (T13), one cold prefill at a time (T15) |
| Decode ceiling | ~58 tok/s with 4 streams at ~135k context each | Every decode step reads the KV of every running token: step ≈ 135 ms + 0.21 ms per 1k tokens in flight, 3.6 tokens accepted per step and stream | More streams at shorter context (T3, T12) |

What the step model gives once stalls are gone:

| Streams × context per stream | Aggregate |
|---|---|
| 4 × 135k (today) | ~56–58 tok/s |
| 4 × 64k | ~76 |
| 6 × 64k | ~100 |
| 8 × 90k | ~100 |

## Server facts the client can rely on

- **Endpoint:** OpenAI-compatible, model `qwen3.8-27b`, context 262144. `/metrics` needs no key.
- **KV pool:** read `kv_cache_size_tokens` from `vllm:cache_config_info` on `/metrics` after each server restart
  (1,254,876 tokens at util 0.72). Live use: `vllm:kv_cache_usage_perc` (0–1).
- **Cache hits per request:** `usage.prompt_tokens_details.cached_tokens` in every response.
- **Cache granularity:** hits come in blocks of 1664 tokens. The model is a hybrid (recurrent GDN layers plus
  attention), so a cached prefix can only be resumed where a GDN state was kept: at the end of the previous prompt,
  at a junction shared by two requests, and since 2026-12-20 every 16,640 tokens.
- **What a prefix change costs:** everything from the last kept state before the first changed token to the end of
  the prompt. A change in the system prompt, tool list or `reasoning_effort` (all rendered at the very top) is a
  full re-prefill. A change at 90 % depth of a 150k prompt costs ~15–32k tokens. Before 12-20 both cost 150k.
- **Prefill speed:** ~2.3k tok/s for short prompts, ~0.9–1k tok/s at 100k+ context. A 200k prefill is 200–250 s of
  GPU time, and chunking on the server only spreads that time over the other streams.
- **Thinking:** on by default at `reasoning_effort: xhigh`. Earlier turns' thinking is rendered into the prompt
  (`preserve_thinking` on). Don't send `presence_penalty`.

## The tweaks, in the order to apply them

### Stage 1: see the breaks (no behaviour change)

- **T13. Log every request:** session id, role, `prompt_tokens`, `cached_tokens`, time to first token, output
  tokens, `finish_reason`, and the event that preceded it (new session, compaction, restart, tool list change).
  - **Flag a prefix break:** `cached_tokens` < 90 % of the previous request's `prompt_tokens` in the same session.
  - **Tell the cause:** `vllm:kv_cache_usage_perc` ≥ 0.85 at that moment means eviction; below it, the client changed
    the prefix.
- **T14. Count breaks weekly by cause.** Target: 0 caused by the client.

Self-test for one session, two consecutive turns:

```sh
# turn 2 must report cached_tokens ≥ turn 1's prompt_tokens − 1664
curl -s "$SPARK_LLM_BASE_URL/chat/completions" -H "Authorization: Bearer $SPARK_API_KEY" \
  -H 'Content-Type: application/json' -d @turn2.json | jq '.usage | {prompt_tokens, cached: .prompt_tokens_details.cached_tokens}'
```

### Stage 2: stop breaking the prefix (expected: stalled share 30 % → < 10 %, busy mean 44 → ~55 tok/s)

- **T4. Byte-stable system prompt per session.** No date, time, cwd, git status, token counters or role names in it.
  Volatile facts go into the newest user or tool message.
- **T5. Fixed tool list and order per session.** No tools added, removed or reordered mid-session; serialise the
  JSON schemas deterministically (sorted keys, fixed whitespace).
- **T6. Constant `reasoning_effort` per session.** For shorter thinking on one turn use `thinking_token_budget`
  (T10), which is not part of the prompt.
- **T7. Append-only history.** Never edit, truncate or summarise earlier messages in place (for example trimming
  old tool outputs). The only rewrite is a deliberate compaction (T3).
- **T8. Echo `reasoning_content` back unchanged** on every past assistant message, under the name the template
  reads (`reasoning_content`; check whether the response delivers it as `reasoning` or `reasoning_content`).
  Dropping or re-wrapping it changes the middle of the prompt on every turn. This is the first suspect for the
  breaks seen since 12-19.
- **T11. No blind retries.** First-token timeout ≥ 300 s. An aborted and retried request queues a second full
  prefill. `finish_reason: length` while still thinking means "raise `max_tokens`", not an answer.
- **T15. One cold prefill at a time.** Before sending a turn, estimate its uncached tokens (new session,
  just-compacted session, or a known break: the whole prompt; otherwise the new tail). If that is > 20k and another
  such turn is in flight, queue it. Two cold prefills in one step were seen to stretch steps to 1.6 s and drop
  generation to 1–3 tok/s. Same total GPU time, half the stall depth; the queued session waits longer for its first
  token.
- **T9. Fan-out shares one prefix and is staggered.** Parallel reviewers and sub-agents send a byte-identical
  prefix (system prompt, tools, task, code context) with the role instruction as the **last** message. Start one,
  wait for its first token, then start the rest. Started together, all N prefill the same context.

### Stage 3: reshape the load (expected: ceiling 58 → ~95–100 tok/s)

Do this after stage 2, as one change, and compare the daily report's Load section before and after.

- **T3. Compact at 64–80k tokens** (today sessions grow toward 256k; the median prompt is ~99k, p90 ~188k). A
  compaction is itself a cold prefill of the compacted context (~20–30k), so compact once and well, and let T15
  queue it. If long tasks suffer at 64k, 8 streams at ≤ 90k reach the same aggregate.
- **T12. In-flight request cap 6** (4 today). Only together with T3: 6 streams at 135k would be slower per stream
  and would not fit the cache.
- **T1. Token-budget admission.** Admit a new session only while Σ(current context of live sessions) + its expected
  size ≤ 0.7 × `kv_cache_size_tokens` (~880k today). Live = a turn in flight or waiting on a tool. Queue new
  sessions, never the turns of running ones. The note of 12-18 said 0.8; the periodic checkpoints added on 12-20
  take up to ~10 % of the pool, so 0.7 keeps the same margin (an estimate, to be confirmed on the KV peak).
- **T2. Backpressure.** Before starting a queued session read `vllm:kv_cache_usage_perc`; above 0.85 wait and poll
  every 10–15 s. This is the safety net for T1's estimate.
- **T10. Thinking budget for light roles.** Summary, triage and classification send
  `"thinking_token_budget": 4096` with `max_tokens` ≥ budget + answer. Implement and review keep the default.
  Lower `reasoning_effort` is not a substitute: on this model `medium` was sometimes longer than `xhigh`.

### Agent-loop hygiene (quality, not speed; for roles that run tests)

- **H1. Failure extract instead of a raw stderr tail:** the assertion message with expected and actual values plus
  the top project frames, runner noise dropped, a few kB at most. It also keeps the appended tail small.
- **H2. Tests are read-only for the implementing agent:** mount them read-only or reject diffs that touch test
  paths, and offer an explicit "impossible, flag it for a human" exit.
- **H3. Blind-diff review:** reviewers get the diff, the task and the test results, not the author's rationale.
  With T9 the four reviewers share one cached prefix.
- **H4. Infra flakes never reach the model:** classify EADDRINUSE, EMFILE, OOM-kill and watchman errors as infra and
  retry once (`jest --no-watchman`, `go test -p 1`) before showing the failure.

## Acceptance

On a busy evening, from the Grafana dashboards and the daily report:

| Metric | After stage 2 | After stage 3 |
|---|---|---|
| Hourly prefix-cache hit rate | ≥ 93 % | ≥ 93 % |
| Prompt tokens recomputed | < 250 tok/s | < 250 tok/s |
| Share of busy minutes stalled | < 10 % | < 10 % |
| Busy-mean generation | ~55 tok/s | ≥ 70, near 100 with 6 warm streams |
| Peak KV use | < 85 % | < 85 % |
| p95 time to first token, continuing turns | < 15 s | < 15 s |
| Client-caused prefix breaks (T14) | 0 | 0 |

## Don't

- Don't change `reasoning_effort`, the tool list or the system prompt mid-session to save tokens: it costs a full
  re-prefill.
- Don't raise concurrency without shortening contexts.
- Don't retry a slow request.
- Don't run the nightly batch through 03:25–03:50: the box's benchmark waits for an idle server and has been
  skipped since 12-16.
