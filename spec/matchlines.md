# Spec: Polymarket soccer moneyline snapshot

## 1. Purpose

Build a **one-off, resumable batch script** that pulls, for every soccer game on
Polymarket:

1. **Resolution data** — final result of the three moneyline outcomes (home win,
   away win, draw), plus the game's score/status.
2. **Price at game start** — a single point-in-time price for each of those three
   outcomes at kickoff.

There is **no cron job, no live polling, and no time-series capture**. All required
values are final and static once a game resolves, so a single backfill plus manual
rechecks is sufficient.

## 2. Decisions

| Topic | Decision |
| --- | --- |
| Markets | Moneyline only: one Yes token each for home win, away win, draw. No spreads, totals, props, exact score, corners, or halves. |
| Games | All events with tag `soccer` (tag id `100350`), open and closed. |
| Price at start | `GET /v2/prices-history?token_id=…&as_of=<kickoff_epoch>`. No `bucket_seconds`, no pagination. |
| Window | Not applicable. One point per token at kickoff. |
| Output | One JSON per game in `data/cache/polymarket/games/<event_id>.json`. |
| Missing data | Represented as `null` ids, `resolution: "pending"`, `start_price: null`, plus a note. No games are skipped silently. |
| Scheduling | None. Manual `--refresh-fails` reruns fill in games that were pending. |

## 3. Data sources

### 3.1 Event enumeration (Gamma API)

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

### 3.2 Price at kickoff (Data API v2)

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

### 3.3 Kickoff timestamp

Event `startDate` is the **creation** timestamp, not kickoff. Derive kickoff in
this order:

1. Moneyline market `gameStartTime` (format `YYYY-MM-DD HH:MM:SS+00`).
2. Event `startTime` (ISO 8601).
3. Event `eventDate` (date only, assume 00:00 UTC, add a warning note).

Convert to UTC; `as_of` uses epoch seconds.

### 3.4 Resolution

From Gamma, not from price history:

- Event: `score` (e.g. `"2-0"`), `ended`, `finishedTimestamp`, `gameStatus`.
- Market: `outcomePrices` is a JSON-encoded array aligned with `outcomes`
  (`["Yes", "No"]`). For a resolved moneyline market, the Yes token price is
  `1` for a win and `0` for a loss; the No token is the inverse. Use the **Yes**
  token consistently.
- `umaResolutionStatus == "resolved"` and `closed == true` confirm resolution.
- `resolution` per line: `"won"`, `"lost"`, or `"pending"`.

## 4. Output

### 4.1 Layout

```
data/cache/polymarket/
├── state.json
└── games/
    ├── 1260464.json
    └── <event_id>.json
```

The script creates these directories. Existing unrelated files under `data/`
are left untouched.

### 4.2 `state.json`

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

### 4.3 Game file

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

## 5. Algorithm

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
   6. Request `as_of` price for each token at kickoff (retry policy below).
   7. Build the game object, set `status`, write atomically via
      `tmp → os.replace`.
4. On `--refresh-fails`, repeat step 3 for games whose file has
   `status: "incomplete"`, **re-fetching event metadata by id** (markets can be
   added after the first pass), not just the cached token ids.
5. On `--refresh`, repeat step 3 for all games regardless of status.

## 6. Resumability

- Enumeration resumes from the persisted keyset cursor; discovered ids are
  persisted before processing.
- Completed games are skipped by default.
- Each game file is written atomically, so an interruption never leaves a
  truncated final file. An unfinished game has no file and is simply re-fetched
  on the next run.
- No `.partial` files are needed: at most three `as_of` requests per game.
- Repeated runs are idempotent unless `--refresh` is given.

## 7. HTTP, rate limits, and errors

- Use stdlib `urllib.request`; no new dependencies.
- Set a descriptive `User-Agent` on every request.
- Documented limits: Gamma `/events` 500 req/10s; Data API `/v2/prices-history`
  200 req/10s. Use modest concurrency (default 4) and small pacing delays.
- Retry `429` and `503` honoring `Retry-After`, with exponential backoff and
  jitter, max 5 attempts. `400`/`404` are recorded as line errors and do not
  abort the run.
- Network exceptions are logged via `loguru` and recorded per line; the script
  continues with other games and exits non-zero only on fatal errors (e.g.
  unwritable cache directory).
- All logging through `loguru`; no `print`.

## 8. CLI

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

## 9. Code organization

- `src/schema.py`: `msgspec.Struct` types for `State`, `Game`, `Line`,
  `StartPrice`, and API response payloads. All schemas live here.
- `src/fetch_matchlines.py`: CLI parsing, HTTP client, enumeration, mapping,
  resolution derivation, cache I/O.
- Fully annotated functions/methods; Google-style docstrings on every public
  module, class, and function. No `Any` unless unavoidable, no `type: ignore`.

## 10. Caveats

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

## 11. Verification checklist

After implementation:

1. Smoke test: `uv run python src/fetch_matchlines.py --max-events 5`; inspect a
   game JSON.
2. Interrupt and rerun: confirm completed games are skipped and `state.json`
   resumes from the saved cursor.
3. `uv run ruff format .`
4. `uv run ruff check . --fix`
5. `uv run ruff check .`
6. `uv run ty check`
