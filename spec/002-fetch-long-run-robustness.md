# Spec 002: Long-run robustness for the matchlines backfill

## 1. Overall task

Make `src/fetch_matchlines.py` able to run unattended for hours without
aborting on transient network failures, while staying inside Polymarket's
documented IP-based rate limits.

On 2026-12-08 21:43 the enumeration walk aborted after three TLS handshake
timeouts (`_ssl.c:1015: The handshake operation timed out`) to one Gamma edge;
an immediate rerun succeeded. Spec 001 §10 / R1 defines the current policy:
three network attempts, then exit. That budget is shorter than the time it
takes for a bad CDN edge to rotate out of DNS, and every request opens a fresh
TLS connection, so the failure is hit constantly over a full backfill.

Goals, in priority order:

1. Retry network-layer failures for a **time budget** instead of a fixed
   three attempts, with capped exponential backoff and jitter.
2. **Never exceed** the documented rate limits, enforced by a shared limiter
   rather than assumed from `--concurrency`.
3. **Reuse TLS connections** so a full backfill performs dozens of handshakes
   instead of tens of thousands.
4. Keep memory flat over long runs.

Non-goals: changing the game-file output contract, adding dependencies (stdlib
only), live polling.

## 2. Adjacent tasks

- Finishing the 001 backfill (T8) with the current script; this spec does not
  change the persisted format, so old and new runs resume from the same cache.
- Downstream ingestion of `data/cache/polymarket/games/*.json` (separate spec).
- Address failover per resolved IP (only if handshake stalls persist after
  this spec; see §13).

## 3. TODO list

Execute in order. Do not start a task without explicit human permission. After
each task the human reviews and commits, and the commit hash replaces
`pending`.

- [x] **T1. Retry policy correctness and time budget**
  - Commit: `1064674`
  - Human verifiable state: with `--network-retry-budget 120`, disconnecting
    the network for ~30 seconds during a run logs retries with growing delays
    and the run continues after reconnecting instead of exiting. A mixed
    sequence (HTTP 429 first, then network errors) still gets the full network
    budget.
  - Reviewer criterion: throttling and network failures have independent
    attempt counters; `TimeoutError` and `http.client.HTTPException` are
    retried like `URLError`/`OSError`; backoff is capped; the retry log names
    the exception class and elapsed seconds.

- [x] **T2. Per-endpoint rate limiter**
  - Commit: `7253827`
  - Human verifiable state: a run with `--concurrency 32 --max-events 200`
    shows requests waiting on the limiter in debug logs, and timestamped
    request starts never exceed 400 Gamma requests or 160 prices-history
    requests in any 10-second window.
  - Reviewer criterion: one thread-safe limiter per endpoint shared by every
    worker; every attempt, including retries and refresh by-id requests, passes
    through it; the limits come from `docs/polymarket/rate_limits.md`.

- [x] **T3. Keep-alive connection pool**
  - Commit: `fcc1264`
  - Human verifiable state: debug logs show connections being reused for
    consecutive requests to the same host, and processing a page is
    measurably faster than before. Forcing a failure (network toggle) discards
    the connection and the next request opens a fresh one.
  - Reviewer criterion: a connection is never reused after any
    exception, non-2xx response, or `Connection: close`; connections are owned
    per thread and never shared across threads; the rate limiter still binds
    after throughput increases.

- [x] **T4. Long-run memory hygiene**
  - Commit: `7efea1e`
  - Human verifiable state: a 1,000-event run holds roughly constant resident
    memory (compare `/usr/bin/time -l` before and after; no growth proportional
    to events processed), and enumeration still reports how many events it
    walked.
  - Reviewer criterion: `enumerate_events` no longer retains every decoded
    `GammaEvent` for the length of the run; its result is a count (or id list)
    and `main` does not depend on the removed payloads.

- [x] **T5. Full-run verification**
  - Commit: `7efea1e` (verification only; no code changes)
  - Human verifiable state: a full run completes or resumes cleanly, the T8
    summary is logged, and `data/cache/polymarket/state.json` plus the game
    files are unchanged in shape.
  - Reviewer criterion: `uv run ruff format .`, `uv run ruff check . --fix`,
    `uv run ruff check .`, and `uv run ty check` all pass; the run's request
    rate stayed under the limits in §8; no game file was written twice for the
    same event in one pass.

## 4. Zero code

This spec contains no implementation code. URLs, constants, and pseudo-code
describe contracts and behaviour only.

## 5. Key constants and config

| Constant | Value |
| --- | --- |
| Gamma `/events` limit | `500 req / 10 s` |
| Data API `/v2/prices-history` limit | `200 req / 10 s` |
| Rate-limit safety factor | `0.8` (effective `400` and `160` req / 10 s) |
| HTTP retry attempts (429/503) | `5` |
| Network retry budget | `300 s` default, `0` = retry forever |
| Backoff base | `1.0 s` |
| Backoff cap | `30.0 s` |
| Per-request timeout | `12.0 s` (`HTTP_TIMEOUT_S`, unchanged) |
| Default concurrency | `4` |
| Keep-alive scope | one `HTTPSConnection` per thread per host |

Source for the limits: `docs/polymarket/rate_limits.md` (IP-based, enforced by
Cloudflare, throttling is queuing rather than immediate rejection).

## 6. Failure model

The observed failure is a TLS handshake timeout, not a connect or read
timeout: the TCP connection succeeds and the handshake never completes within
`HTTP_TIMEOUT_S`. In-process retries re-resolve the hostname, but the OS DNS
cache keeps returning the same edge for the duration of a short retry budget;
a new process later gets a different answer, which is why rerunning appears to
fix it immediately.

Two consequences drive this spec:

- The retry budget must span DNS/edge rotation (minutes), not ~20 seconds.
- Fewer handshakes mean fewer chances to hit a bad edge, so connection reuse
  is a cure, not just an optimization.

Cloudflare also queues requests that exceed IP-based limits. A queued request
that is not served within `HTTP_TIMEOUT_S` looks identical to a handshake
timeout, and the limits are shared by everything on the same public IP, so the
rate limiter (§8) is part of the fix as well.

## 7. Retry policy

Rules for the HTTP helper:

- Two independent budgets:
  - **Throttling** (`429`, `503`): at most `MAX_HTTP_ATTEMPTS = 5`, honoring
    `Retry-After` (clamped to `RETRY_AFTER_MAX_S = 30`) on top of jittered
    exponential backoff. Final code: `http_<status>_exhausted`.
  - **Network layer** (`URLError`, `OSError` including `ssl.SSLError` and
    connection resets, `TimeoutError`, `http.client.HTTPException`): retry
    until the network retry budget is spent, with the same backoff, capped at
    `HTTP_BACKOFF_MAX_S`. Final code: `network_error`.
- The retry budget is wall-clock time measured from the first attempt of one
  request (`time.monotonic`), not a count. `0` means retry indefinitely.
- Backoff for network attempt `n`: `min(base * 2^(n-1), cap)` with uniform
  jitter over the lower half.
- Every attempt passes through the rate limiter (§8) before opening a
  connection.
- On final failure, log via loguru and raise `FetchError` as today. A failed
  page fetch still exits the walk non-zero, but only after the budget; the
  message states the cache is resumable and a rerun continues from the saved
  cursor.
- Log lines include the exception class, `errno` when present, attempt number,
  and elapsed seconds.

Pseudo-code:

```
deadline = monotonic() + budget      # None when budget == 0
network_failures = 0
throttle_failures = 0
loop:
    limiter.wait()
    try:
        return request()
    on HTTPError as e:
        if e.status is retryable and throttle_failures < MAX_HTTP_ATTEMPTS:
            throttle_failures += 1
            sleep(retry_after or backoff(throttle_failures))
            continue
        raise FetchError(code=http_code(e.status))
    on NETWORK_ERRORS as e:
        network_failures += 1
        if deadline is not None and monotonic() >= deadline:
            raise FetchError(code="network_error")
        sleep(backoff(network_failures))
        continue
```

## 8. Rate limiting

- One thread-safe limiter per endpoint, using a minimum interval between
  request starts: `interval = 10 s / (limit * safety_factor)`.
- Endpoint mapping by host and path:
  - `gamma-api.polymarket.com/events*` → Gamma limiter (500 req / 10 s).
  - `data-api.polymarket.com/v2/prices-history` → Data limiter
    (200 req / 10 s).
- The limiter is acquired for every network attempt, including retries, and
  for both keyset pages and refresh-by-id requests.
- A minimum-interval gate is stricter than the sliding window, so it is
  compliant by construction; no burst allowance is implemented.
- Waiting is logged at debug level with the endpoint and wait duration.
- `--rate-limit-factor F` (default `0.8`, `0 < F <= 1`) scales the limits for
  experimentation; `1.0` is the documented limit.

At the effective price limit (16 req/s), a full ~67k-request backfill takes
at least ~70 minutes; that is acceptable for a one-off backfill.

## 9. Connection reuse

- Each worker thread owns a small cache of `HTTPSConnection` objects keyed by
  host (`gamma-api.polymarket.com`, `data-api.polymarket.com`).
- A request sends `GET <path> HTTP/1.1` with the existing `User-Agent`, reads
  the full body, and returns the connection to the cache.
- Discard and recreate the connection after any exception, any non-2xx
  status, or a `Connection: close` response header.
- The connection timeout remains `HTTP_TIMEOUT_S`.
- If the server refuses keep-alive, behavior falls back to one connection per
  request with no change in correctness.

## 10. Resumability and long-run memory

- The existing resumability guarantees are unchanged: state is saved after
  every Gamma page, game files are written atomically, and a killed run
  resumes from the cursor.
- `enumerate_events` must not accumulate decoded events: count them as they
  are processed and return the count. `main` ignores the return value today,
  so this is an internal change.
- The process must be safe to stop with Ctrl-C at any point: the worst case is
  re-fetching the current page.

## 11. CLI

```
uv run python src/fetch_matchlines.py \
  [--cache-dir PATH] [--max-events N] [--concurrency N] \
  [--network-retry-budget SECONDS] [--rate-limit-factor F] \
  [--refresh] [--refresh-fails] [--dry-run]
```

- `--network-retry-budget`: non-negative integer, default `300`; `0` retries
  network failures indefinitely (Ctrl-C still stops the run).
- `--rate-limit-factor`: float in `(0, 1]`, default `0.8`.
- Existing flags keep their documented meaning.

## 12. Code organization

- All changes stay in `src/fetch_matchlines.py`; stdlib only, no new
  dependencies.
- The limiter and the per-thread connection cache are small private helpers
  (for example `_RateLimiter`, `_ThreadedConnectionCache`) next to
  `http_get_bytes`.
- Fully annotated functions, Google-style docstrings, no `Any`, no
  `type: ignore`, per AGENTS.md.

## 13. Caveats

- DNS and edge selection remain under the OS resolver; the script cannot pin
  or rotate CDN addresses. If handshake stalls persist after T1–T3, a follow-up
  task can iterate `getaddrinfo` results with a short per-address timeout.
- If the machine sleeps or loses Wi-Fi for longer than the retry budget, the
  run exits; the cache is resumable. For unattended runs on a laptop, wrap the
  command in `caffeinate`.
- Rate limits are IP-based and shared with other processes on the same
  network; the limiter only governs this script's own traffic.
- Keep-alive is opportunistic; servers may close idle connections and the
  next request will simply reconnect.
- The retry budget applies per request, so a prolonged outage can keep one
  worker busy for the whole budget while others continue; this is intended.

## 14. Verification checklist

After each task:

1. `uv run ruff format .`
2. `uv run ruff check . --fix`
3. `uv run ruff check .`
4. `uv run ty check`

After T5, additionally:

5. A short run with `--max-events 5` writes game files with the same shape as
   before (compare against an existing file).
6. A rate-limit sample at `--concurrency 32` stays under the §8 limits.
7. Interrupt and rerun: state resumes from the saved cursor and complete games
   are still skipped.

## 15. Revisions

- **R1.** Initial spec (2026-12-08): retry-budget correction, rate limiting,
  keep-alive, and memory hygiene, motivated by the TLS handshake abort in the
  001 backfill.
