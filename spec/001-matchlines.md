# Spec 001: Polymarket soccer moneyline snapshot

## 1. Overall task

Build a **one-off, resumable batch script** (`src/fetch_matchlines.py`) that
pulls, for every soccer game on Polymarket:

1. **Resolution data** — final result of the three moneyline outcomes (home
   win, away win, draw), plus the game's score/status.
2. **Price at game start** — a single point-in-time price for each of those
   three outcomes at kickoff.

There is **no cron job, no live polling, and no time-series capture**. All
required values are final and static once a game resolves, so a single backfill
plus manual rechecks is sufficient.

## 2. Adjacent tasks

- **Downstream ingestion** of `data/cache/polymarket/games/*.json` into
  polars/dbt for analysis (separate spec).
- **Post-match rechecks**: manual `--refresh-fails` runs after match days to
  fill in games that were pending (part of this spec, tasks T7–T8).
- **Out of scope, separate specs**: live polling/time-series capture, other
  market types (spreads, totals, props, exact score, corners, halves), and CLOB
  streaming.

## 3. TODO list

Execute in order. Do not start a task without explicit human permission. After
each task the human reviews and commits, and the commit hash replaces
`pending`.

- [x] **T1. Schema module (`src/schema.py`)**
  - Commit: `4abd1d5`
  - Human verifiable state: `uv run python -c "from src.schema import State, Game, Line, StartPrice"` exits 0, and `uv run ty check` reports zero errors.
  - Reviewer criterion: structs cover every field of the output contract in §7; all fields fully annotated; no `Any`, no `type: ignore`.

- [x] **T2. Gamma enumeration with resumable state**
  - Commit: `1fb3552`
  - Human verifiable state: `uv run python src/fetch_matchlines.py --max-events 5 --dry-run` logs five events and writes `data/cache/polymarket/state.json` containing `event_ids` and a cursor; a second run resumes from that cursor instead of page one.
  - Reviewer criterion: `state.json` is written atomically after every page; identical query parameters are sent on every page; no game files are written in `--dry-run`.

- [x] **T3. Event parsing: teams, kickoff, moneyline mapping**
  - Commit: `b599752`
  - Human verifiable state: the dry-run log for one event shows parsed `home`/`away`, the kickoff timestamp with its source (`gameStartTime` → `startTime` → `eventDate`), and the mapped home/away/draw token ids.
  - Reviewer criterion: `"A vs. B"` title suffixes are stripped; a missing draw market is flagged with a note rather than guessed; a date-only kickoff adds a warning note.

- [x] **T4. Data API `as_of` price fetch (new integration)**
  - Commit: `3940e30`
  - Human verifiable state: `uv run python src/fetch_matchlines.py --max-events 1` writes `data/cache/polymarket/games/<event_id>.json` with `start_price` populated for each mapped line (resolution may still be `pending`).
  - Reviewer criterion: only `token_id` and `as_of` are sent (no `bucket_seconds`, `start`, `end`, `interval`, `cursor`); `resolution_seconds` is recorded per point; empty `data` is stored as `start_price: null` plus a note.

- [x] **T5. Resolution derivation and game status**
  - Commit: `88c0e66`
  - Human verifiable state: a finished past game file shows `won`/`lost` per line, and `status: "complete"` appears only when all three lines have ids, a resolution, and a start price.
  - Reviewer criterion: the Yes token is used consistently; `outcomePrices` are aligned with `outcomes`; `umaResolutionStatus` and `closed` are checked; every anomaly is explained in `notes`.

- [x] **T6. Retry, backoff, and per-line errors**
  - Commit: `c86fa91`
  - Human verifiable state: a run that hits throttling logs retries and still completes; a failed line carries a machine-readable `error` while other games continue.
  - Reviewer criterion: `Retry-After` is honored; at most five attempts; `400`/`404` are recorded per line and do not abort; all logging goes through loguru.

- [x] **T7. Refresh flags and concurrency**
  - Commit: `b081f2a`
  - Human verifiable state: a default run skips an already complete game; `--refresh-fails` re-fetches event metadata by id for an incomplete game; `--refresh` reprocesses everything; `--concurrency` changes the number of in-flight requests.
  - Reviewer criterion: `--refresh-fails` re-fetches metadata instead of reusing cached token ids; flag precedence is documented and deterministic.

- [ ] **T8. Full backfill and verification** (backfill paused mid-walk by the user; cache is resumable)
  - Commit: `d5a345d` (summary logging + HTTP timeout tuning; full run and final spot-checks still pending)
  - Human verifiable state: a full run populates `data/cache/polymarket/games/`, logs complete/incomplete counts, and three spot-checked files cover a complete game, a missing-draw game, and a pending future game.
  - Reviewer criterion: `uv run ruff format .`, `uv run ruff check . --fix`, `uv run ruff check .`, and `uv run ty check` all pass.

## 4. Zero code

This spec contains no implementation code. Endpoint listings and JSON payloads
are data contracts, not code; behaviour is described in prose or pseudocode
only.

## 5. Key constants and config

| Constant | Value |
| --- | --- |
| Soccer tag | slug `soccer`, tag id `100350` |
| Gamma events endpoint | `https://gamma-api.polymarket.com/events/keyset` |
| Gamma page size | `limit=50` (`limit=100` returns HTTP 406) |
| Gamma ordering | `order=startDate`, `ascending=false` |
| Data API prices endpoint | `https://data-api.polymarket.com/v2/prices-history` |
| Price query | `token_id=<Yes token>`, `as_of=<kickoff epoch seconds>` |
| Cache directory | `data/cache/polymarket` |
| State file | `data/cache/polymarket/state.json`, `version: 1` |
| Game files | `data/cache/polymarket/games/<event_id>.json` |
| Default concurrency | `4` |
| Retry attempts | `5` (429/503 only, honoring `Retry-After`) |
| Network retry attempts | `3` (network-layer failures on idempotent GETs) |
| Rate limits | Gamma `/events` 500 req/10 s; Data API `/v2/prices-history` 200 req/10 s |
| HTTP client | stdlib `urllib.request`, descriptive `User-Agent` on every request |
| CLI entry point | `uv run python src/fetch_matchlines.py` |

## 6. Data sources

### 6.1 Event enumeration (Gamma API)

```
GET https://gamma-api.polymarket.com/events/keyset
    ?tag_slug=soccer
    &limit=50
    &order=startDate
    &ascending=false
```

- Response: `{"events": [...], "next_cursor": "..."}`.
- Follow `next_cursor` as `after_cursor` until omitted. Re-send **identical**
  parameters on every page.
- `limit=100` returns HTTP 406; use `limit=50`.
- Sets a `User-Agent` header (Cloudflare rejects some clients without one).
- Each event contains nested `markets`, including `sportsMarketType`,
  `gameStartTime`, `clobTokenIds`, `outcomes`, `outcomePrices`,
  `umaResolutionStatus`, `closedTime`, `resolutionSource`.

### 6.2 Price at kickoff (Data API v2)

```
GET https://data-api.polymarket.com/v2/prices-history
    ?token_id=<Yes token id>
    &as_of=<kickoff epoch seconds>
```

- Response: `{"data": [{"timestamp": int, "price": float, "resolution_seconds": int}], "pagination": {...}}`.
- `as_of` means "latest observation at or before this instant".
- **`as_of` must not be combined with `bucket_seconds`, `start`, `end`,
  `interval`, or `cursor`** — the API returns `400 invalid_request`.
- No `bucket_seconds` means the server chooses the best available grain. Recent
  games return an exact tick (`resolution_seconds: 0`); older games return a
  coarser permanent bucket (e.g. 5-minute, `resolution_seconds: 300`). Record
  the value per point.
- Empty `data` is valid: store `start_price: null` with a note.
- Requires a `User-Agent` header.

### 6.3 Kickoff timestamp

Event `startDate` is the **creation** timestamp, not kickoff. Derive kickoff in
this order:

1. Moneyline market `gameStartTime` (format `YYYY-MM-DD HH:MM:SS+00`).
2. Event `startTime` (ISO 8601).
3. Event `eventDate` (date only, assume 00:00 UTC, add a warning note).

Convert to UTC; `as_of` uses epoch seconds.

### 6.4 Resolution

From Gamma, not from price history:

- Event: `score` (e.g. `"2-0"`), `ended`, `finishedTimestamp`, `gameStatus`.
- Market: `outcomePrices` is a JSON-encoded array aligned with `outcomes`
  (`["Yes", "No"]`). For a resolved moneyline market, the Yes token price is
  `1` for a win and `0` for a loss; the No token is the inverse. Use the **Yes**
  token consistently.
- `umaResolutionStatus == "resolved"` and `closed == true` confirm resolution.
- `resolution` per line: `"won"`, `"lost"`, or `"pending"`.

## 7. Output contract

### 7.1 Layout

```
data/cache/polymarket/
├── state.json
└── games/
    ├── 1260464.json
    └── <event_id>.json
```

The script creates these directories. Existing unrelated files under `data/`
are left untouched.

### 7.2 `state.json`

```json
{
  "version": 1,
  "enumeration_complete": false,
  "next_cursor": "opaque cursor or null",
  "event_ids": ["1260464", "1475913"],
  "updated_at": "2026-12-05T00:00:00Z"
}
```

- Written atomically after every Gamma page.
- On restart, if `next_cursor` is present, resume enumeration from it; if
  `enumeration_complete` is true, skip enumeration entirely and iterate the
  stored `event_ids`.

### 7.3 Game file

```json
{
  "event_id": "1260464",
  "slug": "col-jun-cuc-2026-11-08",
  "title": "CDP Junior FC vs. Cúcuta Deportivo FC",
  "home": "CDP Junior FC",
  "away": "Cúcuta Deportivo FC",
  "kickoff": "2026-11-10T00:00:00Z",
  "score": "2-0",
  "ended": true,
  "finished_timestamp": "2026-11-10T01:55:28Z",
  "lines": {
    "home": {
      "market_id": "7599613",
      "token_id": "6705909173…",
      "resolution": "won",
      "resolution_status": "resolved",
      "closed_time": "2026-11-10 03:55:22+00",
      "start_price": {
        "price": 0.555,
        "timestamp": 1794268500,
        "resolution_seconds": 300
      },
      "error": null
    },
    "away": { "...": "…", "resolution": "lost" },
    "draw": { "...": "…", "resolution": "lost" }
  },
  "status": "complete",
  "notes": [],
  "fetched_at": "2026-12-05T00:00:00Z"
}
```

Field rules:

- `home`/`away`: parsed from the event title pattern `"A vs. B"`, with suffixes
  such as `"- More Markets"` and `"- Player Props"` stripped.
- `lines`: always contains exactly `home`, `away`, `draw`. A missing market gets
  `market_id: null`, `token_id: null`, `resolution: "pending"`,
  `resolution_status: null`, `start_price: null`, `error: null`, and a note.
- `start_price`: `{price, timestamp, resolution_seconds}` from `as_of`, or
  `null` when no data is returned or the request failed.
- `error`: short machine-readable code for a failed request (e.g.
  `http_429_exhausted`, `http_400`), otherwise `null`.
- `status`: `"complete"` only when all three lines have ids, are resolved, and
  have a `start_price`; otherwise `"incomplete"`.
- `notes`: array of strings explaining each anomaly (missing draw market,
  date-only kickoff, empty `as_of` data, unresolved game, etc.).
- `fetched_at`: UTC timestamp of the write.

## 8. Algorithm

1. Load `state.json` (create defaults if absent).
2. While enumeration not complete:
   1. Request one Gamma page with the stored `next_cursor`.
   2. Append event ids to `state.json`; persist new cursor; if `next_cursor`
      omitted, set `enumeration_complete: true`.
   3. Process the page's events (step 3) before requesting the next page.
3. For each event id not already backed by a `complete` game file:
   1. Find markets with `sportsMarketType == "moneyline"`.
   2. Map them to home/away/draw via normalized question text against the
      parsed team names. Questions look like `"Will <team> win on <date>?"` and
      `"Will <team A> vs. <team B> end in a draw?"`.
   3. For each mapped market, take the token at the `outcomes` index equal to
      `"Yes"` from `clobTokenIds`.
   4. Derive kickoff from the market's `gameStartTime`, then event `startTime`,
      then `eventDate`.
   5. Determine resolution from `outcomePrices`, `umaResolutionStatus`,
      `closed`.
   6. Request `as_of` price for each token at kickoff (retry policy in §10).
   7. Build the game object, set `status`, write atomically via
      `tmp → os.replace`.
4. On `--refresh-fails`, repeat step 3 for games whose file has
   `status: "incomplete"`, **re-fetching event metadata by id** (markets can be
   added after the first pass), not just the cached token ids.
5. On `--refresh`, repeat step 3 for all games regardless of status.

## 9. Resumability

- Enumeration resumes from the persisted keyset cursor; discovered ids are
  persisted before processing.
- Completed games are skipped by default.
- Each game file is written atomically, so an interruption never leaves a
  truncated final file. An unfinished game has no file and is simply re-fetched
  on the next run.
- No `.partial` files are needed: at most three `as_of` requests per game.
- Repeated runs are idempotent unless `--refresh` is given.

## 10. HTTP, rate limits, and errors

- Use stdlib `urllib.request`; no new dependencies.
- Set a descriptive `User-Agent` on every request.
- Documented limits: Gamma `/events` 500 req/10s; Data API `/v2/prices-history`
  200 req/10s. Use modest concurrency (default 4) and small pacing delays.
- Retry `429` and `503` honoring `Retry-After`, with exponential backoff and
  jitter, max 5 attempts. `400`/`404` are recorded as line errors and do not
  abort the run.
- Network exceptions (connection resets, TLS handshake timeouts) are retried
  on idempotent GETs with the same exponential backoff and jitter, up to
  `MAX_NETWORK_ATTEMPTS = 3` attempts. If all attempts fail they are logged via
  `loguru` and recorded per line; the script continues with other games and
  exits non-zero only on fatal errors (e.g. unwritable cache directory).
- All logging through `loguru`; no `print`.

## 11. CLI

```
uv run python src/fetch_matchlines.py \
  [--cache-dir data/cache/polymarket] \
  [--max-events N] \
  [--concurrency 4] \
  [--refresh] [--refresh-fails] [--dry-run]
```

- `--max-events N`: cap enumeration for smoke tests.
- `--dry-run`: enumerate and log without writing game files.
- `--refresh`: reprocess all games, including completed ones.
- `--refresh-fails`: reprocess only `incomplete` games.

## 12. Code organization

- `src/schema.py`: `msgspec.Struct` types for `State`, `Game`, `Line`,
  `StartPrice`, and API response payloads. All schemas live here.
- `src/fetch_matchlines.py`: CLI parsing, HTTP client, enumeration, mapping,
  resolution derivation, cache I/O.
- Fully annotated functions/methods; Google-style docstrings on every public
  module, class, and function. No `Any` unless unavoidable, no `type: ignore`.

## 13. Caveats

- Future games have no resolution and no start price yet; they are written as
  `incomplete` and filled by a later `--refresh-fails`.
- For older games, `as_of` returns a coarser permanent bucket rather than an
  exact tick; `resolution_seconds` records the grain.
- Some events (e.g. "More Markets" or player-prop events) have no moneyline
  markets; all three lines are null and the game is `incomplete`.
- Older events may be 2-way (no draw market); the draw line is null.
- Home/away mapping relies on the `"A vs. B"` title pattern and question text;
  unmatched markets are flagged rather than guessed.
- Resolution from `outcomePrices` reflects the market's payout, which is the
  source of truth for this dataset, not an independent score feed.

## 14. Verification checklist

After implementation:

1. Smoke test: `uv run python src/fetch_matchlines.py --max-events 5`; inspect a
   game JSON.
2. Interrupt and rerun: confirm completed games are skipped and `state.json`
   resumes from the saved cursor.
3. `uv run ruff format .`
4. `uv run ruff check . --fix`
5. `uv run ruff check .`
6. `uv run ty check`

## 15. Revisions

- **R1. Retry network-layer failures** (2026-12-08). During the T8 backfill a
  TLS handshake to one CloudFront edge timed out after `HTTP_TIMEOUT_S` and
  aborted the whole enumeration walk, although other edges answered the same
  request in about a second. Idempotent GETs now retry `URLError`/`OSError`
  with the same jittered exponential backoff used for throttling, up to
  `MAX_NETWORK_ATTEMPTS = 3` attempts, before surfacing `network_error`
  (see §10). Code: `src/fetch_matchlines.py` (`MAX_NETWORK_ATTEMPTS`,
  `_backoff_delay`, `http_get_bytes`). Commit: `pending`.
