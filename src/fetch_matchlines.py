"""One-off, resumable fetch of Polymarket soccer moneyline snapshots (spec 001).

This module currently implements **T2 only**: Gamma ``/events/keyset``
enumeration with a resumable, atomically persisted cursor in
``data/cache/polymarket/state.json``. Later tasks of spec 001 extend this
file:

* T3 — event parsing (teams, kickoff, moneyline mapping).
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
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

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


def _log_event(event: schema.GammaEvent) -> None:
    """Log one enumerated event at INFO level.

    Args:
        event: The event to log.

    """
    logger.info(
        "enumerated event {} | {} | slug={}",
        event.id,
        event.title or "<no title>",
        event.slug or "<no slug>",
    )


def enumerate_events(
    cache_dir: Path,
    max_events: int | None,
    dry_run: bool,
) -> list[schema.GammaEvent]:
    """Enumerate soccer events with resumable keyset pagination.

    Follows spec §8 steps 1–2: resume from the persisted cursor when present,
    fetch pages until enumeration is complete or ``max_events`` is reached,
    append every discovered event id to the state, and persist the new cursor
    atomically after each page (§7.2). Events are logged but otherwise
    ignored in this task; parsing and game files arrive in T3/T4.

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
            events are only logged in this task and no game files are ever
            written here; the flag guards that promise once T3/T4 add game
            processing.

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
    """Parse the command-line arguments (spec §11, T2 subset).

    Concurrency and refresh flags are added in T7.

    Args:
        argv: Argument list to parse; defaults to ``sys.argv[1:]``.

    Returns:
        The parsed namespace with ``cache_dir``, ``max_events`` and
        ``dry_run`` attributes.

    """
    parser = argparse.ArgumentParser(
        description="Enumerate Polymarket soccer moneyline events (T2 of spec 001).",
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
