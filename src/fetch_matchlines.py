"""One-off, resumable fetch of Polymarket soccer moneyline snapshots (spec 001).

This module implements spec 001 tasks **T2–T3**:

* T2 — Gamma ``/events/keyset`` enumeration with a resumable, atomically
  persisted cursor in ``data/cache/polymarket/state.json``.
* T3 — event parsing: home/away teams from ``"A vs. B"`` titles (with suffix
  stripping), kickoff derivation via the ``gameStartTime`` → ``startTime`` →
  ``eventDate`` chain, and moneyline market mapping onto the home/away/draw
  lines (§6.3, §8 step 3). Parsing is side-effect free; every enumerated
  event is parsed and logged, but no game files are written yet.

Later tasks of spec 001 extend this file:

* T4 — Data API ``as_of`` price fetches and per-game JSON files.
* T5 — resolution derivation and game status.
* T6 — full retry/backoff policy with ``Retry-After`` support.
* T7 — ``--concurrency``, ``--refresh``, ``--refresh-fails`` flags.

Invocation (from the repository root):

    uv run python src/fetch_matchlines.py --max-events 5 --dry-run

Because the script is executed directly, Python puts ``src/`` on
``sys.path[0]``; sibling modules are therefore imported flatly
(``import schema``), not as ``from src.schema import ...``.
"""

from __future__ import annotations

import argparse
import ast
import os
import re
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Literal

import msgspec
from loguru import logger

import schema

# ---------------------------------------------------------------------------
# Constants (spec §5)
# ---------------------------------------------------------------------------

GAMMA_EVENTS_URL = "https://gamma-api.polymarket.com/events/keyset"
"""Base URL of the Gamma events keyset endpoint."""

TAG_SLUG = "soccer"
"""Gamma tag slug selecting soccer events."""

PAGE_SIZE = 50
"""Default Gamma page size (``limit=100`` returns HTTP 406)."""

ORDER_BY = "startDate"
"""Gamma sort field for the keyset walk."""

ASCENDING = "false"
"""Sort direction: newest first."""

USER_AGENT = "socceroor/0.1.0 (Polymarket soccer moneyline backfill)"
"""Descriptive User-Agent sent on every request (Cloudflare rejects some
clients without one)."""

DEFAULT_CACHE_DIR = Path("data/cache/polymarket")
"""Default cache directory holding ``state.json`` and ``games/``."""

STATE_FILENAME = "state.json"
"""Name of the resumable-enumeration state file inside the cache directory."""

HTTP_TIMEOUT_S = 30.0
"""Per-request timeout in seconds."""

HTTP_ATTEMPTS = 3
"""Attempts per request before giving up. The full retry policy (honoring
``Retry-After``, exponential backoff with jitter, and per-line error records)
is implemented in T6; this is the minimal transient-failure guard needed for
enumeration to survive Cloudflare hiccups."""

RETRY_DELAY_S = 1.0
"""Fixed delay between attempts (replaced by exponential backoff in T6)."""

MONEYLINE_MARKET_TYPE = "moneyline"
"""``sportsMarketType`` value identifying the markets mapped to game lines."""

TEAM_SEPARATOR_RE = re.compile(r"\s+vs\.?\s+", re.IGNORECASE)
"""Regex splitting a ``"A vs. B"`` event title into home and away halves."""

TITLE_SUFFIX_RE = re.compile(r"\s+-\s+[A-Za-z]+(?:[ ][A-Za-z]+)*\s*$")
"""Trailing suffix segment (``" - More Markets"``, ``" - Player Props"`` …) to
strip from titles before team parsing; words only, so a hyphen inside a team
name or score is never matched."""

DRAW_KEYWORD_RE = re.compile(r"\bdraw\b", re.IGNORECASE)
"""Regex marking moneyline questions about draws
(``"Will A vs. B end in a draw?"``)."""

MARKET_START_TIME_FORMAT = "%Y-%m-%d %H:%M:%S%z"
"""Gamma market ``gameStartTime`` layout (§6.3 rule 1)."""

LINE_KEYS: tuple[schema.LineKey, ...] = ("home", "away", "draw")
"""The three moneyline lines of a game, in canonical output order."""


KickoffSource = Literal["gameStartTime", "startTime", "eventDate"]
"""Which metadata source produced a kickoff instant (§6.3 rules 1–3)."""


class FetchError(RuntimeError):
    """Raised when a Gamma request or state write fails permanently."""


def utc_now_iso() -> str:
    """Return the current UTC time as an ISO 8601 string with a ``Z`` suffix.

    Seconds are kept (no microseconds) so timestamps round-trip exactly like
    the examples in spec §7.

    Returns:
        An ISO 8601 UTC timestamp, e.g. ``"2026-12-08T13:45:12Z"``.

    """
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def http_get_bytes(url: str, attempts: int = HTTP_ATTEMPTS) -> bytes:
    """Perform a GET request and return the raw response body.

    Transient failures (network errors and retryable HTTP statuses such as
    429/5xx) are retried with a short fixed delay; everything else raises.
    The full retry policy for production runs is added in T6.

    Args:
        url: Absolute HTTPS URL to request.
        attempts: Maximum number of attempts before giving up.

    Raises:
        FetchError: After ``attempts`` are exhausted or on a non-retryable
            HTTP error.

    """
    for attempt in range(1, attempts + 1):
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT_S) as response:
                return response.read()
        except urllib.error.HTTPError as exc:
            retryable_status = exc.code in {429, 500, 501, 502, 503, 504}
            if not retryable_status or attempt == attempts:
                raise FetchError(f"HTTP {exc.code} from {url}") from exc
            logger.warning(
                "HTTP {} from {}; retrying in {:.0f}s (attempt {}/{})",
                exc.code,
                url,
                RETRY_DELAY_S,
                attempt + 1,
                attempts,
            )
        except (urllib.error.URLError, OSError) as exc:
            if attempt == attempts:
                raise FetchError(f"request to {url} failed: {exc}") from exc
            logger.warning(
                "{}; retrying in {:.0f}s (attempt {}/{})",
                exc,
                RETRY_DELAY_S,
                attempt + 1,
                attempts,
            )
        time.sleep(RETRY_DELAY_S)
    raise FetchError(f"unreachable: exhausted retries for {url}")


def build_events_url(cursor: str | None, page_size: int) -> str:
    """Build the Gamma keyset URL for one enumeration request.

    All parameters except the trailing cursor are byte-identical on every
    page of a run (sorted query order guarantees this). The opaque keyset
    cursor encodes a position in the ordered event set and is independent of
    ``limit``, so resuming with a different page size is safe.

    Args:
        cursor: Opaque ``next_cursor`` value from the previous page, or
            ``None`` to start at the first page.
        page_size: Value for the ``limit`` parameter (normally 50; smaller
            only when ``--max-events`` caps enumeration).

    Returns:
        The fully rendered request URL.

    """
    params = {
        "tag_slug": TAG_SLUG,
        "limit": str(page_size),
        "order": ORDER_BY,
        "ascending": ASCENDING,
    }
    if cursor is not None:
        params["after_cursor"] = cursor
    query = urllib.parse.urlencode(sorted(params.items()))
    return f"{GAMMA_EVENTS_URL}?{query}"


def fetch_events_page(cursor: str | None, page_size: int) -> schema.GammaEventsPage:
    """Fetch one page of soccer events from the Gamma keyset endpoint.

    Args:
        cursor: Resume cursor, or ``None`` for the first page.
        page_size: ``limit`` value for this request.

    Returns:
        The decoded page: its events plus the ``next_cursor`` for the next
        page (``None`` on the final page).

    Raises:
        FetchError: On network failure or malformed response payloads.

    """
    url = build_events_url(cursor, page_size)
    logger.debug("GET {}", url)
    raw = http_get_bytes(url)
    try:
        return msgspec.json.decode(raw, type=schema.GammaEventsPage, strict=False)
    except (msgspec.ValidationError, ValueError) as exc:
        raise FetchError(f"malformed Gamma events payload from {url}: {exc}") from exc


def load_state(cache_dir: Path) -> schema.State:
    """Load the resumable enumeration state from ``state.json``.

    Args:
        cache_dir: Cache directory containing the state file.

    Returns:
        The persisted :class:`schema.State`, or fresh defaults when the file
        does not exist yet (spec §8 step 1).

    Raises:
        FetchError: When the state file exists but cannot be read or decoded.

    """
    state_path = cache_dir / STATE_FILENAME
    if not state_path.exists():
        return schema.State()
    try:
        raw = state_path.read_bytes()
    except OSError as exc:
        raise FetchError(f"could not read {state_path}: {exc}") from exc
    try:
        return msgspec.json.decode(raw, type=schema.State)
    except (msgspec.ValidationError, ValueError) as exc:
        raise FetchError(f"corrupt state file {state_path}: {exc}") from exc


def save_state(state: schema.State, cache_dir: Path) -> None:
    """Persist the enumeration state atomically.

    Writes a temporary file inside the cache directory and renames it over
    ``state.json`` (``tmp`` then ``os.replace``, spec §7.2), so an interrupted
    run never leaves a truncated state file behind. The timestamp is stamped
    on every write.

    Args:
        state: State to persist; ``updated_at`` is refreshed in place.
        cache_dir: Cache directory to write into (created if missing).

    Raises:
        FetchError: When the cache directory or state file cannot be written.

    """
    try:
        cache_dir.mkdir(parents=True, exist_ok=True)
        state.updated_at = utc_now_iso()
        tmp_path = cache_dir / f"{STATE_FILENAME}.tmp"
        tmp_path.write_bytes(msgspec.json.encode(state))
        os.replace(tmp_path, cache_dir / STATE_FILENAME)
    except OSError as exc:
        raise FetchError(f"could not write state file in {cache_dir}: {exc}") from exc


# ---------------------------------------------------------------------------
# Event parsing (spec §6.3, §8 step 3; T3)
# ---------------------------------------------------------------------------


def _normalize_team(text: str) -> str:
    """Normalize team or question text for substring matching.

    Accents are folded (``"Cúcuta"`` → ``"cucuta"``, ``"München"`` →
    ``"munchen"``), casing is lowered, and whitespace is collapsed so market
    questions compare reliably against titles that may use slightly different
    spellings.

    Args:
        text: Raw text to normalize.

    Returns:
        The normalized text; empty when the input was blank.

    """
    decomposed = unicodedata.normalize("NFKD", text)
    stripped = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return " ".join(stripped.split()).lower()


def _strip_title_suffixes(title: str) -> str:
    """Strip trailing suffix segments from an event title.

    Titles look like ``"Arsenal vs. Chelsea - More Markets"``; the suffix is
    removed so team parsing sees only ``"A vs. B"`` (§7.3). Suffixes are words
    only (no digits, no hyphens inside a segment), and stripping repeats until
    no further suffix matches, covering stacked suffixes such as
    ``"- More Markets - Player Props"``.

    Args:
        title: Raw event title.

    Returns:
        The title with trailing suffix segments removed.

    """
    stripped = title.rstrip()
    while True:
        match = TITLE_SUFFIX_RE.search(stripped)
        if match is None:
            return stripped
        stripped = stripped[: match.start()].rstrip()


def parse_title(title: str | None) -> tuple[str | None, str | None]:
    """Parse home and away team names from an event title (§7.3).

    Expected pattern: ``"A vs. B"`` (the separator accepts a missing period),
    with trailing suffixes such as ``"- More Markets"`` stripped first.

    Args:
        title: Raw event title, or ``None`` when the API omitted it.

    Returns:
        ``(home, away)`` on success, otherwise ``(None, None)`` when the title
        is missing or does not contain a usable ``"A vs. B"`` pattern.

    """
    if not title or not title.strip():
        return (None, None)
    cleaned = _strip_title_suffixes(title.strip())
    parts = TEAM_SEPARATOR_RE.split(cleaned, maxsplit=1)
    if len(parts) < 2:
        return (None, None)
    home = parts[0].strip()
    away = parts[1].strip()
    if not home or not away:
        return (None, None)
    return (home, away)


def _decode_string_array(text: str | None) -> list[str] | None:
    """Decode a Gamma JSON-encoded string array.

    Fields like ``outcomes`` and ``clobTokenIds`` arrive as strings; older
    payloads are sometimes Python-repr style (`'Yes', 'No'`), so decoding
    falls back to :func:`ast.literal_eval`.

    Args:
        text: JSON (or repr) encoded array string, or ``None``/blank.

    Returns:
        The list of strings, or ``None`` when the input is missing, blank, or
        not an array (or tuple) of strings.

    """
    if text is None or not text.strip():
        return None
    try:
        decoded = msgspec.json.decode(text, type=list[str])
    except (msgspec.ValidationError, ValueError):
        try:
            fallback = ast.literal_eval(text.strip())
        except (SyntaxError, ValueError, TypeError):
            return None
        if isinstance(fallback, (list, tuple)) and all(
            isinstance(item, str) for item in fallback
        ):
            return [str(item) for item in fallback]
        return None
    return decoded


def _to_aware_utc(parsed: datetime) -> datetime:
    """Return a naive datetime as UTC, or convert an aware one to UTC.

    Args:
        parsed: A possibly naive ``datetime``.

    Returns:
        The same instant with ``tzinfo=UTC`` (naive inputs are assumed to be
        already in UTC).

    """
    return (
        parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    )


def _format_utc(parsed: datetime) -> str:
    """Format a datetime as ISO 8601 UTC with a ``Z`` suffix (§7.3 style).

    Args:
        parsed: Any aware or naive datetime; converted to UTC first.

    Returns:
        An ISO 8601 string such as ``"2026-11-10T03:55:22Z"`` (microseconds
        dropped).

    """
    return (
        parsed.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    )


def _parse_tz_aware(raw: str | None) -> datetime | None:
    """Parse a Gamma timestamp string into an aware UTC datetime.

    Both the market layout ``"YYYY-MM-DD HH:MM:SS+00"`` (§6.3 rule 1) and ISO
    8601 (rule 2) are accepted; naive values are assumed to be UTC.

    Args:
        raw: Timestamp string, or ``None``/blank.

    Returns:
        The parsed aware datetime, or ``None`` when unparseable.

    """
    if raw is None or not raw.strip():
        return None
    text = raw.strip()
    try:
        parsed = datetime.strptime(text, MARKET_START_TIME_FORMAT)
    except ValueError:
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
    return _to_aware_utc(parsed)


def _parse_event_date_only(raw: str | None) -> datetime | None:
    """Parse a date-only ``eventDate`` as midnight UTC (§6.3 rule 3).

    Args:
        raw: Date string in ISO format, or ``None``/blank.

    Returns:
        A ``00:00Z`` datetime on that day, or ``None`` when unparseable.

    """
    if raw is None or not raw.strip():
        return None
    try:
        parsed = date.fromisoformat(raw.strip())
    except ValueError:
        return None
    return datetime(parsed.year, parsed.month, parsed.day, tzinfo=UTC)


def _moneyline_markets(event: schema.GammaEvent) -> list[schema.GammaMarket]:
    """Return an event's moneyline markets in a deterministic order.

    Only ``sportsMarketType == "moneyline"`` markets are considered (§8 step
    3.1); other market types are out of scope for this project. Sorting by
    numeric id (when ids are digits) makes candidate selection stable across
    runs.

    Args:
        event: The event whose markets should be filtered and ordered.

    Returns:
        Moneyline markets sorted by id, possibly empty.

    """
    moneyline = [
        market
        for market in event.markets
        if market.sports_market_type == MONEYLINE_MARKET_TYPE
    ]
    return sorted(moneyline, key=lambda market: (market.id.isdigit(), market.id))


def _classify_moneyline_question(
    question_norm: str, home_norm: str, away_norm: str
) -> schema.LineKey | None:
    """Map one moneyline market's normalized question to a line (§8 step 3.2).

    Questions look like ``"Will <team> win on <date>?"`` or ``"Will <team A> vs.
    <team B> end in a draw?"``. Classification prefers the team name that is
    present in the question; when neither team matches, a ``draw`` keyword
    still identifies the draw line — its own question text asserts it, so this
    is not a guess even when title parsing failed and team names are unknown.

    Args:
        question_norm: The market question, already normalized by
            :func:`_normalize_team`; empty disables classification.
        home_norm: Normalized home team name (empty when unparsable).
        away_norm: Normalized away team name (empty when unparsable).

    Returns:
        The matched line key, or ``None`` when the market matches no line and
        should be flagged as unmatched rather than guessed.

    """
    if not question_norm:
        return None
    home_present = bool(home_norm and home_norm in question_norm)
    away_present = bool(away_norm and away_norm in question_norm)
    if home_present != away_present:
        return "home" if home_present else "away"
    if DRAW_KEYWORD_RE.search(question_norm):
        return "draw"
    return None


def _yes_token_id(market: schema.GammaMarket) -> str | None:
    """Return the CLOB token id of a moneyline market's Yes outcome (§8 step 3.3).

    The Yes index in ``outcomes`` is used to pick the aligned entry from
    ``clobTokenIds``; the No token is never needed because resolution reads
    the Yes price consistently (spec §6.4).

    Args:
        market: The moneyline market to extract a token from.

    Returns:
        The Yes token id, or ``None`` when outcomes/token ids are missing,
        misaligned, or contain no ``"Yes"`` entry.

    """
    outcomes = _decode_string_array(market.outcomes)
    tokens = _decode_string_array(market.clob_token_ids)
    if not outcomes or not tokens or len(outcomes) != len(tokens):
        return None
    for index, label in enumerate(outcomes):
        if label.strip().lower() == "yes":
            return tokens[index]
    return None


def _derive_kickoff(
    event: schema.GammaEvent, moneyline_markets: list[schema.GammaMarket]
) -> tuple[str | None, KickoffSource | None]:
    """Derive the kickoff instant per §6.3 and report which source was used.

    Priority order: moneyline market ``gameStartTime``, then event
    ``startTime``, then date-only ``eventDate`` (00:00 UTC). The first parseable
    value wins; all values are converted to UTC.

    Args:
        event: The event being parsed.
        moneyline_markets: Its moneyline markets, in deterministic order.

    Returns:
        ``(kickoff ISO 8601 UTC or None, source used or None)``.

    """
    for market in moneyline_markets:
        parsed = _parse_tz_aware(market.game_start_time)
        if parsed is not None:
            return (_format_utc(parsed), "gameStartTime")
    parsed = _parse_tz_aware(event.start_time)
    if parsed is not None:
        return (_format_utc(parsed), "startTime")
    date_parsed = _parse_event_date_only(event.event_date)
    if date_parsed is not None:
        return (_format_utc(date_parsed), "eventDate")
    return (None, None)


def parse_event(
    event: schema.GammaEvent,
) -> tuple[schema.Game, KickoffSource | None]:
    """Parse one Gamma event into the game-file skeleton of §7.3 (T3).

    Fills in title-derived teams (:func:`parse_title`), kickoff with its
    source (§6.3), the moneyline-to-line mapping with Yes token ids (§8 step
    3), and a ``notes`` entry for every anomaly: unparseable titles, missing or
    unmatched lines (flagged, never guessed — §13), date-only kickoffs, and no
    kickoff at all. Score, end flag, and finished timestamp are copied through
    from the event; start prices and resolution arrive in T4/T5, so ``fetched_at``
    stays unset and ``status`` remains its default ``"incomplete"``.

    Args:
        event: A decoded Gamma event for one soccer match.

    Returns:
        ``(game, kickoff source)`` where the game holds every §7.3 field known
        at this stage and the source is only used for dry-run logging (it is
        not part of the persisted contract).

    """
    game = schema.Game(
        event_id=event.id,
        slug=event.slug,
        title=event.title,
        score=event.score,
        ended=bool(event.ended),
        finished_timestamp=event.finished_timestamp,
    )

    home_raw, away_raw = parse_title(event.title)
    game.home = home_raw
    game.away = away_raw
    if home_raw is None or away_raw is None:
        game.notes.append(
            "could not parse home/away teams from title (expected 'A vs. B')"
        )
    home_norm = _normalize_team(home_raw) if home_raw else ""
    away_norm = _normalize_team(away_raw) if away_raw else ""

    moneyline_markets = _moneyline_markets(event)
    matched: dict[schema.LineKey, schema.GammaMarket] = {}
    for market in moneyline_markets:
        line_key = _classify_moneyline_question(
            _normalize_team(market.question or ""), home_norm, away_norm
        )
        if line_key is not None and line_key not in matched:
            matched[line_key] = market  # deterministic pick; markets are sorted

    for key in LINE_KEYS:
        market = matched.get(key)
        if market is None:
            game.lines[key] = schema.Line()
            game.notes.append(
                f"no moneyline market matched the {key} line; left null (not guessed)"
            )
            continue
        token_id = _yes_token_id(market)
        game.lines[key] = schema.Line(market_id=market.id, token_id=token_id)
        if token_id is None:
            game.notes.append(
                f"{key}: market {market.id} did not expose a 'Yes' outcome token"
            )

    kickoff, source = _derive_kickoff(event, moneyline_markets)
    game.kickoff = kickoff
    if kickoff is None:
        game.notes.append(
            "no kickoff timestamp found in event or moneyline market metadata"
        )
    elif source == "eventDate":
        game.notes.append("kickoff derived from date-only eventDate; assumed 00:00 UTC")

    return (game, source)


def _log_event(event: schema.GammaEvent) -> None:
    """Log one enumerated event together with its parsed summary (T3).

    The summary line carries the event id, title, parsed home/away teams, the
    kickoff timestamp and its source, and the market/token ids mapped onto each
    line; every anomaly note follows on its own line. Parsing is side-effect
    free, so this runs in every mode without touching game files (§11).

    Args:
        event: The event to log.

    """
    game, kickoff_source = parse_event(event)
    logger.info(
        "parsed event {} | title={} | home={} | away={} | kickoff={} (source={}) | lines {}",
        game.event_id,
        game.title or "<no title>",
        game.home or "<unparsed title>",
        game.away or "<unparsed title>",
        game.kickoff or "<none found>",
        kickoff_source or "<none>",
        "; ".join(
            f"{key} market={line.market_id or 'none'} token={line.token_id or 'none'}"
            for key, line in game.lines.items()
        ),
    )
    for note in game.notes:
        logger.info("event {} — note: {}", game.event_id, note)


def enumerate_events(
    cache_dir: Path,
    max_events: int | None,
    dry_run: bool,
) -> list[schema.GammaEvent]:
    """Enumerate soccer events with resumable keyset pagination.

    Follows spec §8 steps 1–2: resume from the persisted cursor when present,
    fetch pages until enumeration is complete or ``max_events`` is reached,
    append every discovered event id to the state, and persist the new cursor
    atomically after each page (§7.2). Each event is parsed (T3) and logged;
    game files arrive in T4, so no game data is written here regardless of the
    ``dry_run`` flag.

    When ``--max-events N`` is set, pages are requested at that size (capped
    at 50) so the stored cursor points exactly past the last counted event —
    nothing is silently skipped on resume. Gamma's keyset cursor encodes a
    position in the ordered event set and is independent of ``limit``, so
    resuming with a different page size later remains correct.

    Args:
        cache_dir: Cache directory containing ``state.json``.
        max_events: Cap on events enumerated in this run, or ``None`` for no
            cap.
        dry_run: Whether game processing is disabled (spec §11). Enumerated
            events are only parsed and logged; the flag guards that promise
            once T4 adds game files.

    Returns:
        The events counted toward the run's cap, in enumeration order. An
        empty list is returned when enumeration was already complete.

    Raises:
        FetchError: On network or state-file failure.

    """
    state = load_state(cache_dir)

    if state.enumeration_complete:
        logger.info(
            "enumeration already complete; {} event id(s) stored in state",
            len(state.event_ids),
        )
        return []

    page_size = PAGE_SIZE if max_events is None else min(PAGE_SIZE, max_events)
    remaining_cap = max_events  # ``None`` means no cap
    discovered: list[schema.GammaEvent] = []

    if dry_run:
        logger.debug("dry run: enumeration only; no game files will be written")

    while True:
        page = fetch_events_page(state.next_cursor, page_size)

        known_ids = set(state.event_ids)
        new_count = 0
        for event in page.events:
            if event.id not in known_ids:
                known_ids.add(event.id)
                state.event_ids.append(event.id)
                new_count += 1

        cursor_exhausted = page.next_cursor is None
        if cursor_exhausted:
            state.enumeration_complete = True
        else:
            state.next_cursor = page.next_cursor
        save_state(state, cache_dir)  # atomically after every page (§7.2)

        take = (
            len(page.events)
            if remaining_cap is None
            else min(len(page.events), remaining_cap)
        )
        discovered.extend(page.events[:take])
        for event in page.events[:take]:
            _log_event(event)
        logger.debug(
            "page done: {} event(s), {} new; cursor {}",
            len(page.events),
            new_count,
            state.next_cursor or "exhausted",
        )

        if remaining_cap is not None:
            remaining_cap -= take
        if cursor_exhausted or (remaining_cap is not None and remaining_cap <= 0):
            break

    logger.info(
        "enumeration finished this run: {} event(s); state holds {} id(s) total",
        len(discovered),
        len(state.event_ids),
    )
    return discovered


def _positive_int(value: str) -> int:
    """Parse a command-line argument as a strictly positive integer.

    Args:
        value: The raw argument string.

    Returns:
        The parsed value, which must be at least 1.

    Raises:
        argparse.ArgumentTypeError: When the value is not an integer >= 1.

    """
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError(f"{value} must be >= 1")
    return parsed


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments (spec §11).

    Concurrency and refresh flags are added in T7.

    Args:
        argv: Argument list to parse; defaults to ``sys.argv[1:]``.

    Returns:
        The parsed namespace with ``cache_dir``, ``max_events`` and
        ``dry_run`` attributes.

    """
    parser = argparse.ArgumentParser(
        description="Enumerate Polymarket soccer moneyline events (spec 001).",
    )
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=DEFAULT_CACHE_DIR,
        metavar="PATH",
        help=f"Cache directory holding state.json (default: {DEFAULT_CACHE_DIR})",
    )
    parser.add_argument(
        "--max-events",
        type=_positive_int,
        default=None,
        metavar="N",
        help="Cap the number of events enumerated in this run (smoke tests).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Enumerate and log without writing game files.",
    )
    return parser.parse_args(argv)


def main() -> int:
    """CLI entry point: run one enumeration pass and report the outcome.

    Returns:
        ``0`` on success, ``1`` on a fatal fetch or state error. Only fatal
        errors (unwritable cache directory, corrupt state file) exit non-zero;
        transient network failures are retried inside the request helpers.

    """
    args = parse_args()
    try:
        enumerate_events(Path(args.cache_dir), args.max_events, args.dry_run)
    except FetchError as exc:
        logger.error("fatal fetch error: {}", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
