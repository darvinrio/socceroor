"""One-off, resumable fetch of Polymarket soccer moneyline snapshots (spec 001).

This module implements spec 001 tasks **T2–T8**:

* T2 — Gamma ``/events/keyset`` enumeration with a resumable, atomically
  persisted cursor in ``data/cache/polymarket/state.json``.
* T3 — event parsing: home/away teams from ``"A vs. B"`` titles (with suffix
  stripping), kickoff derivation via the ``gameStartTime`` → ``startTime`` →
  ``eventDate`` chain, and moneyline market mapping onto the home/away/draw
  lines (§6.3, §8 step 3).
* T4 — Data API v2 ``as_of`` kickoff price reads (§6.2) for every mapped
  moneyline line, plus the first atomically written per-game JSON snapshots
  under ``data/cache/polymarket/games/`` (§7.3, §8 step 3). Each enumerated
  event is processed as its Gamma page arrives, before the next page is
  requested (§8 step 2.3); outside ``--dry-run`` the game file is written.
* T5 — resolution derivation from Gamma market metadata (§6.4): every mapped
  moneyline line gets its Yes-token-derived ``resolution`` plus verbatim
  ``resolution_status``/``closed_time``, with per-line notes for anomalies;
  the game-level ``status`` is finalized after start prices are fetched
  (§7.3 field rules).
* T6 — retry/backoff policy (§10; spec 002 T1): at most
  :data:`MAX_HTTP_ATTEMPTS` attempts per request for throttling responses,
  retries limited to HTTP ``429``/``503`` with ``Retry-After`` honored on top
  of exponential backoff and jitter; network exceptions (e.g. TLS handshake
  timeouts via ``URLError``/``OSError``/``TimeoutError``/
  ``http.client.HTTPException``) are retried on idempotent GETs until the
  wall-clock :data:`DEFAULT_NETWORK_RETRY_BUDGET_S` budget
  (``--network-retry-budget``) is spent, with the same capped backoff. The
  throttling and network budgets have independent counters. Every failed
  request is logged via loguru and carries a machine-readable code, so one line
  records its own error while the run continues with the others (§7.3
  ``error``, §10).

* Spec 002 T2 — per-endpoint rate limiting (§8): one thread-safe
  minimum-interval limiter per endpoint (:class:`_RateLimiter`, bundled by
  :class:`_EndpointRateLimiters`) is shared by every worker for a run; every
  network attempt — including retries and refresh-by-id fetches — waits on
  the limiter for its endpoint (Gamma ``/events`` 500 req/10 s, Data API
  ``/v2/prices-history`` 200 req/10 s, from
  ``docs/polymarket/rate_limits.md``) scaled by ``--rate-limit-factor``
  before opening a connection.

* Spec 002 T3 — keep-alive connection reuse (§9): each worker thread owns a
  small cache of ``HTTPSConnection`` objects keyed by host
  (:class:`_ThreadedConnectionCache`); a successful 2xx response's body is
  read in full and its connection stays in the thread's cache for the next
  request to the same host, while any exception, non-2xx status, or
  ``Connection: close`` response discards and closes the connection so the
  next attempt opens a fresh connection. Connections are never shared
  across threads, and the per-endpoint rate limiter (T2) still paces every
  attempt, reused or not.

* Spec 002 T4 — long-run memory hygiene (§10): enumeration processes each
  Gamma page as it arrives and counts its events instead of retaining every
  decoded :class:`schema.GammaEvent` for the length of the run;
  :func:`enumerate_events` returns the count walked (and ``main`` does not
  depend on the decoded payloads), so resident memory stays flat over a
  full backfill rather than growing with the number of events processed.

* T7 — refresh flags and concurrency (§8 steps 4–5, §11): ``--refresh`` /
  ``--refresh-fails`` reprocess cached games by re-fetching each event's full
  Gamma metadata **by id** (markets can be added after the first pass); a
  default run skips events backed by complete game files (§8 step 3, §9);
  ``--concurrency`` (default :data:`DEFAULT_CONCURRENCY`, §5) bounds in-flight
  per-event requests via a bounded thread pool (§10).

 * T8 — full-backfill verification: after a non-dry-run pass, log the
   complete/incomplete totals across every cached game snapshot so a full run
   can be inspected at a glance (spec §14, task T8).

Invocation (from the repository root):

    uv run python src/fetch_matchlines.py --max-events 5 --dry-run

Because the script is executed directly, Python puts ``src/`` on
``sys.path[0]``; sibling modules are therefore imported flatly
(``import schema``), not as ``from src.schema import ...``.
"""

from __future__ import annotations

import argparse
import ast
import http.client
import os
import random
import re
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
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

GAMMA_EVENTS_BY_ID_URL = "https://gamma-api.polymarket.com/events"
"""Base URL of the Gamma ``/events`` endpoint, used for single-event fetches by
id (§8 step 4). The ``id`` parameter must be a single integer — comma-separated
lists are rejected with HTTP 422 — so refresh passes request events one at a
time."""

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

DATA_API_PRICES_URL = "https://data-api.polymarket.com/v2/prices-history"
"""Base URL of the Data API v2 ``prices-history`` endpoint (§5, §6.2)."""

GAMES_DIR_NAME = "games"
"""Directory under the cache dir holding one JSON snapshot per game event."""

HTTP_TIMEOUT_S = 12.0
"""Per-request timeout in seconds.

Deliberately well above the observed healthy-response latency (Gamma keyset
pages ~1–2 s, Data API ``as_of`` reads under 1 s) but low enough that an
intermittent connection-level stall — which receives nothing for the whole
window — fails fast and is retried from the last persisted cursor (§9) instead
of burning half a minute per occurrence."""

DEFAULT_CONCURRENCY = 4
"""Default number of in-flight per-event requests for ``--concurrency`` (§5,
§11): bounded parallelism over modest thread counts so the documented Gamma
and Data API rate limits are comfortably respected at default settings."""

MAX_HTTP_ATTEMPTS = 5
"""Maximum throttling attempts per request before giving up (§5, §10; spec 002
§7). Retries apply only to the statuses in :data:`RETRYABLE_HTTP_STATUSES`,
and this counter is independent of the network retry budget; every other
failure is recorded — per line when it belongs to a game — instead of stalling
the run."""

DEFAULT_NETWORK_RETRY_BUDGET_S = 300
"""Default wall-clock budget, in seconds, for retrying network-layer failures
(spec 002 §5, §7, §11; ``--network-retry-budget``).

Measured with :func:`time.monotonic` from the first attempt of one request,
independently of the throttling counter for HTTP ``429``/``503`` responses.
The budget spans DNS/CDN-edge rotation, which a fixed three-attempt budget
did not (spec 002 §6). ``0`` retries network failures indefinitely; Ctrl-C
still stops the run.
"""

RETRYABLE_HTTP_STATUSES = frozenset({429, 503})
"""HTTP status codes eligible for retry with backoff (§5, §10): throttling
responses only. Other statuses (e.g. ``400``/``404``) are recorded per line
without being retried or aborting the run (§10)."""

HTTP_BACKOFF_BASE_S = 1.0
"""Base delay of the exponential backoff; it doubles on every retry attempt."""

HTTP_BACKOFF_MAX_S = 30.0
"""Ceiling for the exponential backoff, in seconds (spec 002 §5, §7), so a
long network outage is polled at most every :data:`HTTP_BACKOFF_MAX_S` seconds
against the jittered delay."""

RETRY_AFTER_MAX_S = 30.0
"""Safety ceiling applied to a server-provided ``Retry-After`` wait, so a
pathological value cannot stall the run (§10: honor ``Retry-After``)."""

GAMMA_EVENTS_RATE_LIMIT_PER_10S = 500
"""Documented Gamma ``/events`` limit in requests per 10 s (spec 002 §5, §8).

Source: ``docs/polymarket/rate_limits.md`` (Gamma API ``/events`` row). The
limit is IP-based and enforced by Cloudflare throttling (queuing), so this
script's own traffic is paced below it by :class:`_EndpointRateLimiters`
rather than relying on ``--concurrency`` alone."""

DATA_API_PRICES_HISTORY_RATE_LIMIT_PER_10S = 200
"""Documented Data API ``/v2/prices-history`` limit in requests per 10 s
(spec 002 §5, §8). Source: ``docs/polymarket/rate_limits.md`` (Data API v2
``/v2/prices-history`` row); see :data:`GAMMA_EVENTS_RATE_LIMIT_PER_10S`."""

RATE_LIMIT_WINDOW_S = 10.0
"""Window, in seconds, over which the documented per-endpoint limits in
:class:`_EndpointRateLimiters` apply (spec 002 §5: limits are per 10 s)."""

DEFAULT_RATE_LIMIT_FACTOR = 0.8
"""Default safety factor scaling the documented rate limits (spec 002 §5,
§8, §11; ``--rate-limit-factor``): the effective limits are 400 Gamma
``/events`` and 160 Data API ``/v2/prices-history`` requests per 10 s, inside
the documented 500 and 200. ``1.0`` is the documented limit."""

ERROR_CODE_NETWORK = "network_error"
"""Line error code for a request that failed at the network layer (§7.3)."""

ERROR_CODE_MALFORMED_PAYLOAD = "malformed_payload"
"""Line error code for a response that arrived cleanly as JSON but violated
the expected schema."""

ERROR_CODE_FETCH_FAILED = "fetch_failed"
"""Fallback line error code when a failed request carries no more specific one
(§7.3 ``error``); unreachable in practice since every :func:`FetchError` raised
by the request helpers sets a code."""

MONEYLINE_MARKET_TYPE = "moneyline"
"""``sportsMarketType`` value identifying the markets mapped to game lines."""

RESOLUTION_PRICE_EPSILON = 0.01
"""Tolerance on a resolved market's Yes price when classifying a line (§6.4).

A resolved moneyline market pays out exactly 1 (win) or 0 (loss); anything
within this distance of either end is accepted as such, and everything in
between stays ``"pending"`` with a note rather than being silently guessed.
"""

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
    """Raised when a request, payload decode, or state write fails permanently.

    Attributes:
        code: Short machine-readable reason for the failure — an HTTP status
            (``"http_400"``), retry exhaustion (``"http_429_exhausted"``),
            ``"network_error"``, ``"malformed_payload"``, or a state I/O code —
            letting callers record per-line errors in game files (§7.3). ``None``
            when no such classification applies, e.g. cache-file failures.

    """

    def __init__(self, message: str, code: str | None = None) -> None:
        super().__init__(message)
        self.code = code


def utc_now_iso() -> str:
    """Return the current UTC time as an ISO 8601 string with a ``Z`` suffix.

    Seconds are kept (no microseconds) so timestamps round-trip exactly like
    the examples in spec §7.

    Returns:
        An ISO 8601 UTC timestamp, e.g. ``"2026-12-08T13:45:12Z"``.

    """
    return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _parse_retry_after(header_value: str | None) -> float | None:
    """Parse an HTTP ``Retry-After`` header value into seconds (§10).

    The integer-seconds form is accepted; the HTTP-date form (RFC 7231) is also
    handled for robustness. Missing, blank, or unparseable values yield ``None``
    so the caller falls back to exponential backoff with jitter.

    Args:
        header_value: Raw ``Retry-After`` header value, or ``None`` when the
            response did not send one.

    Returns:
        The non-negative number of seconds the server asked to wait, or ``None``.

    """
    if header_value is None or not header_value.strip():
        return None
    text = header_value.strip()
    try:
        return max(0.0, float(text))
    except ValueError:
        pass  # not seconds; fall through to the HTTP-date form
    try:
        when = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None
    if when is None:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)  # bare HTTP-dates are treated as UTC
    return max(0.0, (when - datetime.now(UTC)).total_seconds())


def _backoff_delay(attempt: int) -> float:
    """Compute the jittered exponential backoff before retrying (§10).

    Args:
        attempt: One-based number of the attempt that just failed.

    Returns:
        Seconds to sleep: :data:`HTTP_BACKOFF_BASE_S` doubled per attempt and
        capped at :data:`HTTP_BACKOFF_MAX_S` (spec 002 §7), with uniform
        jitter over the capped value's lower half.

    """
    capped = HTTP_BACKOFF_BASE_S
    for _ in range(attempt - 1):
        capped *= 2.0
        if capped >= HTTP_BACKOFF_MAX_S:
            capped = HTTP_BACKOFF_MAX_S
            break
    return random.uniform(capped / 2.0, capped)


def _network_error_errno(exc: OSError | http.client.HTTPException) -> int | None:
    """Return the ``errno`` carried by a network-layer failure, when present.

    ``URLError`` wraps the underlying ``OSError`` as its ``reason`` (for
    example a ``TimeoutError`` with ``errno`` 110 from a stalled TLS handshake)
    while its own ``errno`` is usually ``None``, so the reason is unwrapped.
    ``http.client.HTTPException`` failures carry no ``errno`` and yield ``None``.

    Args:
        exc: The network-layer exception being logged.

    Returns:
        The failure's ``errno``, or ``None`` when it has none.

    """
    if isinstance(exc, OSError) and exc.errno is not None:
        return exc.errno
    if isinstance(exc, urllib.error.URLError):
        reason = exc.reason
        if isinstance(reason, OSError):
            return reason.errno
    return None


def _retry_delay(retry_after_header: str | None, attempt: int) -> float:
    """Compute the delay before retrying a throttled request (§10).

    Honors the server's ``Retry-After`` header when present — clamped to
    :data:`RETRY_AFTER_MAX_S` so a pathological value cannot stall the run —
    otherwise falls back to :func:`_backoff_delay`.

    Args:
        retry_after_header: Raw ``Retry-After`` header value of the throttling
            response currently being retried, or ``None`` when it sent none.
        attempt: One-based number of the attempt that just failed.

    Returns:
        Seconds to sleep before the next attempt.

    """
    retry_after = _parse_retry_after(retry_after_header)
    if retry_after is not None:
        return min(retry_after, RETRY_AFTER_MAX_S)
    return _backoff_delay(attempt)


def _is_connection_close(header_value: str | None) -> bool:
    """Return whether a ``Connection`` response header asks to close (§9).

    The header is a comma-separated token list, so ``"close"`` is matched
    per token, case-insensitively (e.g. ``"keep-alive, close"`` counts).
    A missing header never counts as close here; the response's own
    ``will_close`` flag additionally covers HTTP/1.0-style closes that are
    implied rather than spelled out in the header.

    Args:
        header_value: Raw ``Connection`` header value, or ``None`` when the
            response sent none.

    Returns:
        ``True`` when any token of the header is ``close``.

    """
    if header_value is None:
        return False
    return any(token.strip().lower() == "close" for token in header_value.split(","))


def _parse_request_url(url: str) -> tuple[str, str, int, str]:
    """Split an absolute URL into connection parameters and a request selector.

    The selector is the path (``"/"`` when empty) plus the query string when
    present — exactly the request target sent on the wire (§9). The port
    defaults to 443 for ``https`` and 80 for ``http``.

    Args:
        url: Absolute URL to request.

    Returns:
        ``(scheme, host, port, selector)`` for the request.

    Raises:
        FetchError: When the URL has no supported scheme or host, or its
            port is malformed; coded :data:`ERROR_CODE_NETWORK` since no
            request could be attempted at all.

    """
    parsed = urllib.parse.urlparse(url)
    scheme = parsed.scheme.lower()
    host = parsed.hostname
    if scheme not in {"http", "https"} or host is None:
        raise FetchError(
            f"unsupported or malformed URL {url!r}: expected an absolute "
            "http(s) URL with a host",
            code=ERROR_CODE_NETWORK,
        )
    try:
        port = parsed.port
    except ValueError as exc:
        raise FetchError(
            f"malformed port in URL {url!r}: {exc}", code=ERROR_CODE_NETWORK
        ) from exc
    if port is None:
        port = 443 if scheme == "https" else 80
    selector = parsed.path or "/"
    if parsed.query:
        selector = f"{selector}?{parsed.query}"
    return (scheme, host, port, selector)


def _http_error_code(status: int, exhausted: bool) -> str:
    """Build the machine-readable code recorded for a failed request (§7.3).

    Args:
        status: HTTP status code of the failing response.
        exhausted: Whether every allowed attempt was made and all were still
            throttled; retry exhaustion produces an ``_exhausted`` suffix so
            codes read like ``"http_429_exhausted"`` (§7.3 example).

    Returns:
        A code like ``"http_400"`` or ``"http_503_exhausted"``.

    """
    return f"http_{status}{'_exhausted' if exhausted else ''}"


class _RateLimiter:
    """Thread-safe minimum-interval limiter for one endpoint (spec 002 §8).

    The next allowed request-start slot is tracked under a lock, and the
    sleep until that slot is held under the lock with the following slot
    anchored to the actual wake time, so sleep jitter cannot compress the
    spacing between consecutive starts below ``interval_s``. A minimum
    interval is stricter than the documented sliding window, so pacing by
    interval is compliant by construction; no burst allowance is
    implemented (§8).

    Attributes:
        interval_s: Minimum seconds between consecutive request starts.
    """

    def __init__(self, name: str, interval_s: float) -> None:
        """Create a limiter for one endpoint.

        Args:
            name: Endpoint label used in wait log lines, e.g.
                ``"gamma-api.polymarket.com/events"``.
            interval_s: Minimum interval between request starts, in seconds:
                ``RATE_LIMIT_WINDOW_S / (limit_per_10s * factor)`` (§8).

        Raises:
            ValueError: When ``interval_s`` is not positive.

        """
        if interval_s <= 0:
            raise ValueError(
                f"rate limiter interval must be positive, got {interval_s}"
            )
        self._name = name
        self._interval_s = interval_s
        self._lock = threading.Lock()
        self._next_available_s = 0.0

    @property
    def interval_s(self) -> float:
        """Return the minimum interval between request starts, in seconds."""
        return self._interval_s

    def wait(self) -> None:
        """Block until this limiter's next slot, reserving it for this caller.

        Under the lock, the caller sleeps until ``max(now, next slot)`` and
        the following slot is anchored to the actual wake time
        (``wake + interval``), so a late wake-up delays the next slot instead
        of compressing the spacing. A wait longer than zero is logged at
        debug level with the endpoint name and the wait duration (§8).
        """
        with self._lock:
            now = time.monotonic()
            scheduled_s = max(now, self._next_available_s)
            wait_s = scheduled_s - now
            if wait_s > 0:
                logger.debug(
                    "rate limiter {}: waiting {:.3f}s (min interval {:.3f}s)",
                    self._name,
                    wait_s,
                    self._interval_s,
                )
                time.sleep(wait_s)
            self._next_available_s = time.monotonic() + self._interval_s


class _EndpointRateLimiters:
    """One shared :class:`_RateLimiter` per endpoint used by this script (§8).

    Endpoint mapping, by host and path: ``gamma-api.polymarket.com/events*``
    (both the keyset enumeration path and refresh-by-id requests) uses the
    Gamma limiter (:data:`GAMMA_EVENTS_RATE_LIMIT_PER_10S` req/10 s), and
    ``data-api.polymarket.com/v2/prices-history`` uses the Data API limiter
    (:data:`DATA_API_PRICES_HISTORY_RATE_LIMIT_PER_10S` req/10 s); both
    limits come from ``docs/polymarket/rate_limits.md`` and are scaled by
    ``rate_limit_factor``. URLs matching neither endpoint are not paced.
    One instance is created per run in :func:`main` and shared by every
    worker thread, so the limit binds across the whole process regardless
    of ``--concurrency``.

    Attributes:
        gamma: Limiter for Gamma ``/events`` requests.
        data: Limiter for Data API ``/v2/prices-history`` requests.
        rate_limit_factor: Safety factor applied to the documented limits.
    """

    def __init__(self, rate_limit_factor: float = DEFAULT_RATE_LIMIT_FACTOR) -> None:
        """Create the per-endpoint limiters scaled by ``rate_limit_factor``.

        Args:
            rate_limit_factor: Fraction of the documented limits to use,
                in ``(0, 1]`` (default :data:`DEFAULT_RATE_LIMIT_FACTOR`);
                ``1.0`` is the documented limit (§8, §11).

        Raises:
            ValueError: When ``rate_limit_factor`` is outside ``(0, 1]``.

        """
        if not 0 < rate_limit_factor <= 1:
            raise ValueError(
                f"rate limit factor must be in (0, 1], got {rate_limit_factor}"
            )
        self.rate_limit_factor = rate_limit_factor
        self.gamma = _RateLimiter(
            "gamma-api.polymarket.com/events",
            RATE_LIMIT_WINDOW_S / (GAMMA_EVENTS_RATE_LIMIT_PER_10S * rate_limit_factor),
        )
        self.data = _RateLimiter(
            "data-api.polymarket.com/v2/prices-history",
            RATE_LIMIT_WINDOW_S
            / (DATA_API_PRICES_HISTORY_RATE_LIMIT_PER_10S * rate_limit_factor),
        )

    def wait_for_url(self, url: str) -> None:
        """Wait on the limiter for ``url``'s endpoint (§8).

        Routes by parsed host and path: Gamma ``/events*`` paths (keyset
        pages and refresh-by-id requests alike) wait on the Gamma limiter,
        the Data API ``/v2/prices-history`` path waits on the Data limiter,
        and any other URL returns immediately.

        Args:
            url: Absolute URL whose request is about to start.

        """
        parsed = urllib.parse.urlparse(url)
        host = parsed.hostname or ""
        if host == "gamma-api.polymarket.com" and parsed.path.startswith("/events"):
            self.gamma.wait()
        elif host == "data-api.polymarket.com" and parsed.path == "/v2/prices-history":
            self.data.wait()


class _ThreadedConnectionCache:
    """Per-thread cache of keep-alive connections keyed by host (spec 002 §9).

    Each thread owns at most one ``HTTPSConnection`` per host (scheme and
    port included in the key), held in :class:`threading.local` storage, so
    a connection is only ever used by the thread that created it and is
    never shared across threads. Connections stay in the owner's cache
    after a fully read 2xx response and are reused by that thread's next
    request to the same host; :meth:`discard` removes and closes a
    connection — after any exception, any non-2xx status, or a
    ``Connection: close`` response — so the next attempt opens a fresh TLS
    connection. When a worker thread exits, its cached connections are
    released with its thread-local storage. One instance is created per run
    in :func:`main` and shared by every worker, exactly like the rate
    limiters: sharing the cache object does not share connections, because
    the connections themselves live in per-thread storage.
    """

    def __init__(self) -> None:
        """Create an empty cache; each thread's connections start absent."""
        self._local = threading.local()

    @staticmethod
    def _cache_key(scheme: str, host: str, port: int) -> str:
        """Build the cache key for one endpoint origin.

        Args:
            scheme: URL scheme, ``"https"`` or ``"http"``.
            host: URL host name.
            port: Effective port for the scheme/host.

        Returns:
            The ``"<scheme>://<host>:<port>"`` key, also used in log lines.

        """
        return f"{scheme}://{host}:{port}"

    def _thread_connections(self) -> dict[str, http.client.HTTPConnection]:
        """Return the calling thread's connection dict, creating it on demand.

        Returns:
            The calling thread's ``{cache key: connection}`` mapping. Only
            ever touched by its owning thread, so no locking is needed.

        """
        connections: dict[str, http.client.HTTPConnection] | None = getattr(
            self._local, "connections", None
        )
        if connections is None:
            connections = {}
            self._local.connections = connections
        return connections

    def get_or_create(
        self, scheme: str, host: str, port: int
    ) -> http.client.HTTPConnection:
        """Return this thread's keep-alive connection for an origin (§9).

        Reuses the cached connection when this thread already holds one for
        the origin, otherwise creates and caches a new
        ``HTTPSConnection`` (or ``HTTPConnection`` for ``http`` URLs) with
        the :data:`HTTP_TIMEOUT_S` timeout. The connection is not opened
        yet — ``http.client`` connects lazily on the first request. Either
        way the outcome is logged at debug level with the thread name, so
        consecutive requests to one host show reuse in the logs.

        Args:
            scheme: URL scheme, ``"https"`` or ``"http"``.
            host: URL host name.
            port: Effective port for the scheme/host.

        Returns:
            This thread's connection for the origin, ready for a request.

        """
        key = self._cache_key(scheme, host, port)
        connections = self._thread_connections()
        existing = connections.get(key)
        if existing is not None:
            logger.debug(
                "reusing keep-alive connection to {} (thread {})",
                key,
                threading.current_thread().name,
            )
            return existing
        created: http.client.HTTPConnection = (
            http.client.HTTPSConnection(host, port=port, timeout=HTTP_TIMEOUT_S)
            if scheme == "https"
            else http.client.HTTPConnection(host, port=port, timeout=HTTP_TIMEOUT_S)
        )
        connections[key] = created
        logger.debug(
            "opening new connection to {} (thread {})",
            key,
            threading.current_thread().name,
        )
        return created

    def discard(
        self,
        scheme: str,
        host: str,
        port: int,
        connection: http.client.HTTPConnection,
        reason: str,
    ) -> None:
        """Discard a connection so it is never reused again (§9).

        Removes the connection from this thread's cache (when it is the
        cached one for the origin) and closes it. Closing is best-effort:
        a failure to close is logged at debug level and never masks the
        original error that led to the discard.

        Args:
            scheme: URL scheme of the discarded connection's origin.
            host: Host name of the discarded connection's origin.
            port: Effective port of the discarded connection's origin.
            connection: The connection to remove and close.
            reason: Why the connection is being discarded, for the log line
                (e.g. an exception name, an HTTP status, or
                ``"Connection: close"``).

        """
        key = self._cache_key(scheme, host, port)
        connections = self._thread_connections()
        if connections.get(key) is connection:
            del connections[key]
        try:
            connection.close()
        except (OSError, http.client.HTTPException) as exc:
            logger.debug("closing discarded connection to {} failed: {}", key, exc)
        logger.debug("discarded connection to {}: {}", key, reason)


_DEFAULT_RATE_LIMITERS = _EndpointRateLimiters()
"""Process-wide default limiters used when a caller passes no ``rate_limiters``."""

_DEFAULT_CONNECTION_CACHE = _ThreadedConnectionCache()
"""Process-wide default cache used when a caller passes no ``connection_cache``.

Connections still live in per-thread storage inside it, so sharing this
object across threads never shares a connection between them (§9)."""


def http_get_bytes(
    url: str,
    network_retry_budget_s: float = DEFAULT_NETWORK_RETRY_BUDGET_S,
    rate_limiters: _EndpointRateLimiters | None = None,
    connection_cache: _ThreadedConnectionCache | None = None,
) -> bytes:
    """Perform a GET request and return the raw response body (§10; spec 002 T1).

    Retry policy (§5, §10; spec 002 §7): throttling and network failures have
    independent counters. The statuses in :data:`RETRYABLE_HTTP_STATUSES`
    (``429``/``503``) are retried at most :data:`MAX_HTTP_ATTEMPTS` throttling
    attempts, honoring ``Retry-After`` on top of exponential backoff with
    jitter. Network-layer failures — ``URLError``, ``OSError`` (including
    ``ssl.SSLError`` and connection resets), ``TimeoutError``, and
    ``http.client.HTTPException`` — are retried with the same capped backoff
    (:data:`HTTP_BACKOFF_MAX_S`) until the wall-clock ``network_retry_budget_s``
    budget measured from the first attempt is spent, because the GETs are
    idempotent and a stalled CDN edge is usually transient but may need
    minutes of DNS/edge rotation to clear (spec 002 §6). A budget of ``0``
    retries network failures indefinitely. Everything else surfaces as a
    :class:`FetchError` carrying a machine-readable code, so callers record
    per-line errors (§7.3) while the run continues with the remaining lines
    and games (§10); a failed page fetch exits the walk only after its budget
    is spent, and the failure message states the cache is resumable.

    Every attempt — the first and every retry — first waits on the rate
    limiter for ``url``'s endpoint (§8), so retries count against the same
    per-endpoint budget as first attempts.

    Keep-alive (spec 002 §9): each attempt acquires this thread's cached
    connection to the URL's host from ``connection_cache`` — reusing the
    connection a previous 2xx response on this thread left behind, or
    opening a fresh one — and sends ``GET <path> HTTP/1.1`` with the
    ``User-Agent`` header over it. A 2xx response's body is read in full
    and its connection returned to the cache, unless the response asks to
    close (``Connection: close`` / ``will_close``). Any exception and any
    non-2xx status discard and close the connection instead, so it is
    never reused; the retry then opens a fresh connection. Redirects are
    not followed: like every other non-2xx status, a 3xx surfaces as a
    :class:`FetchError` (``http_3xx``) after its connection is discarded.

    Args:
        url: Absolute HTTPS URL to request.
        network_retry_budget_s: Wall-clock budget in seconds for network-layer
            retries of this one request; ``0`` retries indefinitely.
        rate_limiters: Shared per-endpoint limiters for this run; ``None``
            uses the process-wide :data:`_DEFAULT_RATE_LIMITERS`.
        connection_cache: Per-thread keep-alive connection cache for this
            run; ``None`` uses the process-wide
            :data:`_DEFAULT_CONNECTION_CACHE`. Connections themselves are
            held per thread either way (§9).

    Raises:
        FetchError: After the relevant budget is exhausted or on a
            non-retryable failure; its ``code`` attribute carries the
            machine-readable reason (e.g. ``"http_404"``,
            ``"http_429_exhausted"``, or ``"network_error"``).

    """
    scheme, host, port, selector = _parse_request_url(url)
    started_at = time.monotonic()
    deadline = (
        None if network_retry_budget_s == 0 else started_at + network_retry_budget_s
    )
    throttle_failures = 0
    network_failures = 0
    attempt = 0
    effective_rate_limiters = (
        _DEFAULT_RATE_LIMITERS if rate_limiters is None else rate_limiters
    )
    effective_connection_cache = (
        _DEFAULT_CONNECTION_CACHE if connection_cache is None else connection_cache
    )
    while True:
        attempt += 1
        effective_rate_limiters.wait_for_url(url)
        connection = effective_connection_cache.get_or_create(scheme, host, port)
        try:
            connection.request(
                "GET",
                selector,
                headers={
                    "User-Agent": USER_AGENT,
                    "Accept-Encoding": "identity",
                    "Connection": "keep-alive",
                },
            )
            response = connection.getresponse()
            status = response.status
            if not 200 <= status < 300:
                # Never reuse a connection after a non-2xx response (§9):
                # discard it before any retry or failure is reported, so
                # the next attempt opens a fresh connection.
                retry_after_header = response.getheader("Retry-After")
                effective_connection_cache.discard(
                    scheme, host, port, connection, f"HTTP {status} response"
                )
                throttle_failures += 1
                retryable_status = status in RETRYABLE_HTTP_STATUSES
                if retryable_status and throttle_failures < MAX_HTTP_ATTEMPTS:
                    delay = _retry_delay(retry_after_header, throttle_failures)
                    elapsed_s = time.monotonic() - started_at
                    logger.warning(
                        "HTTP {} from {} after {:.1f}s elapsed "
                        "(attempt {}, throttle failure {}/{}); retrying in {:.1f}s",
                        status,
                        url,
                        elapsed_s,
                        attempt,
                        throttle_failures,
                        MAX_HTTP_ATTEMPTS,
                        delay,
                    )
                    time.sleep(delay)
                    continue
                elapsed_s = time.monotonic() - started_at
                raise FetchError(
                    f"HTTP {status} from {url} failed after {attempt} attempt(s) "
                    f"over {elapsed_s:.1f}s; cache is resumable and a rerun "
                    "continues from the saved cursor",
                    code=_http_error_code(status, exhausted=retryable_status),
                )
            body = response.read()
            if response.will_close or _is_connection_close(
                response.getheader("Connection")
            ):
                effective_connection_cache.discard(
                    scheme, host, port, connection, "Connection: close response"
                )
            else:
                logger.debug(
                    "connection to {}://{}:{} kept in cache for reuse (thread {})",
                    scheme,
                    host,
                    port,
                    threading.current_thread().name,
                )
            return body
        except (
            urllib.error.URLError,
            OSError,
            TimeoutError,
            http.client.HTTPException,
        ) as exc:
            # Never reuse a connection after any exception (§9): discard it
            # so the retry (or a later request) opens a fresh connection.
            effective_connection_cache.discard(
                scheme,
                host,
                port,
                connection,
                f"{type(exc).__name__}: {exc}",
            )
            # The GETs are idempotent, and a stalled TLS handshake to one CDN
            # edge is transient, so retry until the time budget is spent (§10;
            # spec 002 §7). Throttling failures above keep their own counter.
            network_failures += 1
            now = time.monotonic()
            elapsed_s = now - started_at
            if deadline is not None and now >= deadline:
                raise FetchError(
                    f"request to {url} failed after {elapsed_s:.1f}s "
                    f"({type(exc).__name__}: {exc}); cache is resumable and a "
                    "rerun continues from the saved cursor",
                    code=ERROR_CODE_NETWORK,
                ) from exc
            delay = _backoff_delay(network_failures)
            errno = _network_error_errno(exc)
            errno_text = f" errno={errno}" if errno is not None else ""
            logger.warning(
                "network error from {}: {} ({}){} after {:.1f}s elapsed "
                "(attempt {}, network failure {}); retrying in {:.1f}s",
                url,
                type(exc).__name__,
                exc,
                errno_text,
                elapsed_s,
                attempt,
                network_failures,
                delay,
            )
            time.sleep(delay)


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


def fetch_events_page(
    cursor: str | None,
    page_size: int,
    network_retry_budget_s: float = DEFAULT_NETWORK_RETRY_BUDGET_S,
    rate_limiters: _EndpointRateLimiters | None = None,
    connection_cache: _ThreadedConnectionCache | None = None,
) -> schema.GammaEventsPage:
    """Fetch one page of soccer events from the Gamma keyset endpoint.

    Args:
        cursor: Resume cursor, or ``None`` for the first page.
        page_size: ``limit`` value for this request.
        network_retry_budget_s: Wall-clock budget in seconds for network-layer
            retries of this request; ``0`` retries indefinitely (spec 002 §7).
        rate_limiters: Shared per-endpoint limiters for this run; ``None``
            uses the process-wide defaults (spec 002 §8).
        connection_cache: Per-thread keep-alive connection cache for this
            run; ``None`` uses the process-wide defaults (spec 002 §9).

    Returns:
        The decoded page: its events plus the ``next_cursor`` for the next
        page (``None`` on the final page).

    Raises:
        FetchError: On network failure or malformed response payloads.

    """
    url = build_events_url(cursor, page_size)
    logger.debug("GET {}", url)
    raw = http_get_bytes(
        url,
        network_retry_budget_s=network_retry_budget_s,
        rate_limiters=rate_limiters,
        connection_cache=connection_cache,
    )
    try:
        return msgspec.json.decode(raw, type=schema.GammaEventsPage, strict=False)
    except (msgspec.ValidationError, ValueError) as exc:
        raise FetchError(
            f"malformed Gamma events payload from {url}: {exc}",
            code=ERROR_CODE_MALFORMED_PAYLOAD,
        ) from exc


# ---------------------------------------------------------------------------
# Data API v2 as_of price reads (spec §6.2; T4)
# ---------------------------------------------------------------------------


def build_prices_url(token_id: str, as_of_epoch: int) -> str:
    """Build the Data API v2 ``prices-history`` URL for a single ``as_of`` read.

    Only ``token_id`` and ``as_of`` are sent — never ``bucket_seconds``,
    ``start``, ``end``, ``interval``, or ``cursor`` (§6.2): combining any of
    those with ``as_of`` returns HTTP 400 ``invalid_request``. Query keys are
    sorted so the rendered URL is byte-identical across runs, which keeps
    resumable behavior deterministic (§9).

    Args:
        token_id: CLOB token id to query (the Yes side of a moneyline market).
        as_of_epoch: Kickoff instant in epoch seconds; the API returns the
            latest observation at or before this instant.

    Returns:
        The fully rendered request URL.

    """
    params = {"token_id": token_id, "as_of": str(as_of_epoch)}
    return f"{DATA_API_PRICES_URL}?{urllib.parse.urlencode(sorted(params.items()))}"


def fetch_start_price(
    token_id: str,
    as_of_epoch: int,
    network_retry_budget_s: float = DEFAULT_NETWORK_RETRY_BUDGET_S,
    rate_limiters: _EndpointRateLimiters | None = None,
    connection_cache: _ThreadedConnectionCache | None = None,
) -> schema.PricesHistoryPage:
    """Fetch the kickoff price observations for one outcome token via ``as_of``.

    Args:
        token_id: CLOB token id to query (the Yes side of a moneyline market).
        as_of_epoch: Kickoff instant in epoch seconds; only observations at or
            before it are returned (§6.2).
        network_retry_budget_s: Wall-clock budget in seconds for network-layer
            retries of this request; ``0`` retries indefinitely (spec 002 §7).
        rate_limiters: Shared per-endpoint limiters for this run; ``None``
            uses the process-wide defaults (spec 002 §8).
        connection_cache: Per-thread keep-alive connection cache for this
            run; ``None`` uses the process-wide defaults (spec 002 §9).

    Returns:
        The decoded page. ``data`` is empty when no observation exists at or
        before the requested instant, which is valid — callers treat it as a
        missing start price plus a note rather than an error (§6.2).

    Raises:
        FetchError: On network failure or malformed response payloads.

    """
    url = build_prices_url(token_id, as_of_epoch)
    logger.debug("GET {}", url)
    raw = http_get_bytes(
        url,
        network_retry_budget_s=network_retry_budget_s,
        rate_limiters=rate_limiters,
        connection_cache=connection_cache,
    )
    try:
        return msgspec.json.decode(raw, type=schema.PricesHistoryPage, strict=False)
    except (msgspec.ValidationError, ValueError) as exc:
        raise FetchError(
            f"malformed prices-history payload from {url}: {exc}",
            code=ERROR_CODE_MALFORMED_PAYLOAD,
        ) from exc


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


# ---------------------------------------------------------------------------
# Resolution derivation (spec §6.4; T5)
# ---------------------------------------------------------------------------


def _decode_outcome_prices(text: str | None) -> list[float] | None:
    """Decode Gamma's JSON-encoded ``outcomePrices`` array into floats (§6.4).

    Prices arrive as strings — typically ``["1", "0"]`` on a resolved market,
    occasionally numeric or Python-repr encoded like the other array fields —
    so decoding mirrors :func:`_decode_string_array`: strict JSON first, then
    an ``ast.literal_eval`` fallback that also coerces numeric-looking string
    items. Booleans are rejected (they are ints, but never prices).

    Args:
        text: Raw JSON-encoded price-array string, or ``None``/blank.

    Returns:
        The price floats in the order of ``outcomes``, or ``None`` when the
        input is missing, blank, or not an array of floats (or numeric strings).

    """
    if text is None or not text.strip():
        return None
    try:
        decoded = msgspec.json.decode(text, type=list[float])
    except (msgspec.ValidationError, ValueError):
        decoded = None
    if decoded is not None:
        return decoded
    try:
        fallback = ast.literal_eval(text.strip())
    except (SyntaxError, ValueError, TypeError):
        return None
    if not isinstance(fallback, (list, tuple)):
        return None
    values: list[float] = []
    for item in fallback:
        if isinstance(item, bool):  # bools are ints; never prices
            return None
        value: float | None = None
        if isinstance(item, str):
            try:
                value = float(item)
            except ValueError:
                return None
        elif isinstance(item, (int, float)):
            value = float(item)
        if value is None:
            return None
        values.append(value)
    return values


def _derive_line_resolution(
    game: schema.Game, line_key: schema.LineKey, market: schema.GammaMarket
) -> None:
    """Derive one moneyline line's resolution from its Gamma market (§6.4).

    Resolution is read exclusively from the Yes side: ``outcomes`` and
    ``outcomePrices`` are aligned arrays, and for a resolved moneyline market
    the Yes price is 1 (win) or 0 (loss); the No token is never consulted. A
    line only counts as resolved when both confirmation fields agree —
    ``umaResolutionStatus == "resolved"`` together with ``closed == true``
    (§6.4, reviewer criteria); otherwise it stays ``"pending"``, and the raw
    ``umaResolutionStatus``/``closedTime`` values are stored verbatim on the
    line (T3 wiring in :func:`parse_event`).

    Every anomaly is explained in ``game.notes`` instead of being guessed: a
    market marked resolved but not closed, outcome prices that are missing or
    misaligned with outcomes (or have no Yes entry), and Yes prices that are
    neither 0 nor 1 within :data:`RESOLUTION_PRICE_EPSILON`. Markets that are
    simply not resolved yet (pending future games) need no note — their
    ``resolution_status`` carries the verbatim Gamma value.

    Args:
        game: The game whose line is mutated; notes are appended to it.
        line_key: Which of the three lines this market belongs to.
        market: The Gamma moneyline market mapped onto ``line_key``.

    """
    line = game.lines[line_key]
    resolved_status = (market.uma_resolution_status or "").strip().lower() == "resolved"

    if resolved_status and market.closed is not True:
        game.notes.append(
            f"{line_key}: market {market.id} is marked resolved but `closed` is not true"
        )
        return
    if not resolved_status:
        return  # pending/proposed/etc.; resolution stays "pending", status stored verbatim

    outcomes = _decode_string_array(market.outcomes)
    prices = _decode_outcome_prices(market.outcome_prices)
    yes_index = None
    if outcomes is not None:
        for index, label in enumerate(outcomes):
            if label.strip().lower() == "yes":
                yes_index = index
                break
    if (
        outcomes is None
        or prices is None
        or yes_index is None
        or len(prices) != len(outcomes)
    ):
        game.notes.append(
            f"{line_key}: market {market.id} did not expose a usable aligned "
            "Yes outcome price for resolution"
        )
        return

    yes_price = prices[yes_index]
    if abs(yes_price - 1.0) <= RESOLUTION_PRICE_EPSILON:
        line.resolution = "won"
    elif abs(yes_price) <= RESOLUTION_PRICE_EPSILON:
        line.resolution = "lost"
    else:
        game.notes.append(
            f"{line_key}: resolved market {market.id} has an unexpected Yes price "
            f"{yes_price}"
        )


def _derive_game_status(game: schema.Game) -> schema.GameStatus:
    """Return ``"complete"`` when all three lines are fully resolved (§7.3, T5).

    Per the §7.3 field rules a game is complete only when every line carries a
    market id and token id, a resolution other than ``"pending"``, and a start
    price; anything missing keeps it ``"incomplete"`` so later ``--refresh-fails``
    runs (T7) can re-derive the file (§13).

    Args:
        game: The game whose lines are inspected.

    Returns:
        ``"complete"`` or ``"incomplete"`` per §7.3.

    """
    return (
        "complete"
        if all(
            line.market_id is not None
            and line.token_id is not None
            and line.resolution != "pending"
            and line.start_price is not None
            for line in game.lines.values()
        )
        else "incomplete"
    )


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
    3) and — for every mapped line — the T5 resolution derived from the
    market's Yes outcome price (§6.4), plus verbatim ``resolution_status``/
    ``closed_time``. A ``notes`` entry explains every anomaly: unparseable
    titles, missing or unmatched lines (flagged, never guessed — §13),
    date-only kickoffs, no kickoff at all, and resolution-side anomalies
    (markets that are simply not resolved yet are normal state, not notes).
    Score, end flag, and finished timestamp are copied through from the event;
    start prices are fetched by :func:`process_enumerated_event`, which also
    finalizes ``status`` once every line has one (§7.3 field rules), so
    ``fetched_at`` stays unset here and ``status`` remains its default
    ``"incomplete"``.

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
        game.lines[key] = schema.Line(
            market_id=market.id,
            token_id=token_id,
            resolution_status=market.uma_resolution_status,
            closed_time=market.closed_time,
        )
        if token_id is None:
            game.notes.append(
                f"{key}: market {market.id} did not expose a 'Yes' outcome token"
            )
        _derive_line_resolution(game, key, market)

    kickoff, source = _derive_kickoff(event, moneyline_markets)
    game.kickoff = kickoff
    if kickoff is None:
        game.notes.append(
            "no kickoff timestamp found in event or moneyline market metadata"
        )
    elif source == "eventDate":
        game.notes.append("kickoff derived from date-only eventDate; assumed 00:00 UTC")

    return (game, source)


def _log_parsed_summary(
    game: schema.Game, kickoff_source: KickoffSource | None
) -> None:
    """Log the parsed summary of one enumerated event (T3).

    The summary line carries the event id, title, parsed home/away teams, the
    kickoff timestamp and its source, and — for each line — the market/token
    ids mapped onto it plus its derived resolution; every anomaly note follows
    on its own line. Runs in every mode without touching disk; game files are
    written separately by :func:`process_enumerated_event`.

    Args:
        game: The parsed game skeleton produced by :func:`parse_event`.
        kickoff_source: Which metadata source derived the kickoff (§6.3), used
            for logging only — it is not part of the persisted contract.

    """
    logger.info(
        "parsed event {} | title={} | home={} | away={} | kickoff={} (source={}) | lines {}",
        game.event_id,
        game.title or "<no title>",
        game.home or "<unparsed title>",
        game.away or "<unparsed title>",
        game.kickoff or "<none found>",
        kickoff_source or "<none>",
        "; ".join(
            f"{key} market={line.market_id or 'none'} token={line.token_id or 'none'} "
            f"resolution={line.resolution}"
            for key, line in game.lines.items()
        ),
    )
    for note in game.notes:
        logger.info("event {} — note: {}", game.event_id, note)


# ---------------------------------------------------------------------------
# Kickoff price fetches and game persistence (spec §6.2, §7.3; T4)
# ---------------------------------------------------------------------------


def kickoff_epoch(kickoff_iso: str | None) -> int | None:
    """Convert an ISO 8601 kickoff string to epoch seconds (§6.3).

    Args:
        kickoff_iso: Kickoff as stored in the game contract, or ``None``/blank
            when no kickoff could be derived from event metadata.

    Returns:
        The instant in epoch seconds, or ``None`` when absent/unparseable.

    """
    parsed = _parse_tz_aware(kickoff_iso)
    return None if parsed is None else int(parsed.timestamp())


def pick_start_price(points: list[schema.PricePoint]) -> schema.StartPrice | None:
    """Reduce a ``prices-history`` page to the single kickoff price (§6.2).

    The API answers "latest observation at or before this instant", so the
    newest point returned is the price at game start. Empty input means no
    observation existed, which is valid: the caller stores a null start price
    plus a note rather than treating it as an error (§6.2).

    Args:
        points: Price points from the Data API response (possibly empty).

    Returns:
        The newest point — carrying its own ``resolution_seconds`` grain, which
        is persisted per point (§6.2) — or ``None`` when no points were
        returned.

    """
    if not points:
        return None
    latest = max(points, key=lambda point: point.timestamp)
    return schema.StartPrice(
        price=latest.price,
        timestamp=latest.timestamp,
        resolution_seconds=latest.resolution_seconds,
    )


def _fetch_start_prices(
    game: schema.Game,
    network_retry_budget_s: float = DEFAULT_NETWORK_RETRY_BUDGET_S,
    rate_limiters: _EndpointRateLimiters | None = None,
    connection_cache: _ThreadedConnectionCache | None = None,
) -> None:
    """Populate ``start_price`` for every mapped line with one ``as_of`` read.

    At most three requests per game (§9): one per line that has a Yes token and
    a derivable kickoff. A request failure never aborts the run (§10): after the
    retry policy is exhausted the failing line carries a machine-readable
    ``error`` code, an explanatory note, and a null start price, while the
    remaining lines — and every later game — continue unaffected.

    Args:
        game: The parsed game skeleton; its lines are mutated in place.
        network_retry_budget_s: Wall-clock budget in seconds for network-layer
            retries of each start-price request; ``0`` retries indefinitely
            (spec 002 §7).
        rate_limiters: Shared per-endpoint limiters for this run; ``None``
            uses the process-wide defaults (spec 002 §8).
        connection_cache: Per-thread keep-alive connection cache for this
            run; ``None`` uses the process-wide defaults (spec 002 §9).

    """
    epoch = kickoff_epoch(game.kickoff)
    for key in LINE_KEYS:
        line = game.lines[key]
        if line.token_id is None or epoch is None:
            continue  # nothing to query; parse_event already noted the missing part
        try:
            page = fetch_start_price(
                line.token_id,
                epoch,
                network_retry_budget_s=network_retry_budget_s,
                rate_limiters=rate_limiters,
                connection_cache=connection_cache,
            )
        except FetchError as exc:
            code = exc.code if exc.code is not None else ERROR_CODE_FETCH_FAILED
            logger.warning(
                "event {}: {} start-price request failed ({}): {}",
                game.event_id,
                key,
                code,
                exc,
            )
            line.error = code
            game.notes.append(f"{key}: start-price request failed: {exc}")
            continue
        line.start_price = pick_start_price(page.data)
        if line.start_price is None:
            game.notes.append(
                f"{key}: no price data returned at kickoff (empty as_of response)"
            )
            logger.warning("event {}: {} had no prices at kickoff", game.event_id, key)
        else:
            logger.debug(
                "event {}: {} start price={} ts={} bucket={}s",
                game.event_id,
                key,
                line.start_price.price,
                line.start_price.timestamp,
                line.start_price.resolution_seconds,
            )


def save_game(game: schema.Game, cache_dir: Path) -> None:
    """Persist one game snapshot atomically (§7.3, §9).

    Writes ``games/<event_id>.json`` via a temporary file and ``os.replace``,
    so an interruption never leaves a truncated game file behind. The write is
    stamped with ``fetched_at`` on every call.

    Args:
        game: The game object to persist; ``fetched_at`` is set in place.
        cache_dir: Cache directory holding the ``games/`` subdirectory (created
            if missing).

    Raises:
        FetchError: When the games directory or file cannot be written.

    """
    games_dir = cache_dir / GAMES_DIR_NAME
    try:
        games_dir.mkdir(parents=True, exist_ok=True)
        game.fetched_at = utc_now_iso()
        path = games_dir / f"{game.event_id}.json"
        tmp_path = games_dir / f"{game.event_id}.json.tmp"
        tmp_path.write_bytes(msgspec.json.encode(game))
        os.replace(tmp_path, path)
    except OSError as exc:
        raise FetchError(f"could not write game file in {games_dir}: {exc}") from exc


def process_enumerated_event(
    event: schema.GammaEvent,
    cache_dir: Path,
    dry_run: bool,
    network_retry_budget_s: float = DEFAULT_NETWORK_RETRY_BUDGET_S,
    rate_limiters: _EndpointRateLimiters | None = None,
    connection_cache: _ThreadedConnectionCache | None = None,
) -> schema.Game:
    """Parse one enumerated event and either log or fully persist it (T4).

    Parsing happens once per event (§8 step 2.3): the T3 summary is logged in
    every mode, then — outside ``--dry-run`` only — kickoff start prices are
    fetched via Data API ``as_of`` reads (§6.2), the game-level status is
    derived from all three lines (T5, §7.3 field rules), and the snapshot is
    written atomically. Line resolutions arrive with :func:`parse_event`, so a
    finished game re-derived on rerun still lands on ``"complete"`` (§9).

    Args:
        event: A decoded Gamma event for one soccer match.
        cache_dir: Cache directory holding ``state.json`` and ``games/``.
        dry_run: When ``True``, nothing touches disk — the promise from T2's
            reviewer criteria holds once game files exist here (§11).
        network_retry_budget_s: Wall-clock budget in seconds for network-layer
            retries of each start-price request; ``0`` retries indefinitely
            (spec 002 §7).
        rate_limiters: Shared per-endpoint limiters for this run; ``None``
            uses the process-wide defaults (spec 002 §8).
        connection_cache: Per-thread keep-alive connection cache for this
            run; ``None`` uses the process-wide defaults (spec 002 §9).

    Returns:
        The parsed :class:`schema.Game`; persisted to disk unless ``dry_run``.

    """
    game, kickoff_source = parse_event(event)
    _log_parsed_summary(game, kickoff_source)
    if not dry_run:
        _fetch_start_prices(
            game,
            network_retry_budget_s=network_retry_budget_s,
            rate_limiters=rate_limiters,
            connection_cache=connection_cache,
        )
        game.status = _derive_game_status(game)
        save_game(game, cache_dir)
        logger.info("event {} wrote game file status={}", game.event_id, game.status)
    return game


# ---------------------------------------------------------------------------
# Refresh flags and concurrency (spec §8 steps 4–5; T7)
# ---------------------------------------------------------------------------


def fetch_event_by_id(
    event_id: str,
    network_retry_budget_s: float = DEFAULT_NETWORK_RETRY_BUDGET_S,
    rate_limiters: _EndpointRateLimiters | None = None,
    connection_cache: _ThreadedConnectionCache | None = None,
) -> schema.GammaEvent:
    """Fetch one event's full Gamma metadata directly by id (§8 step 4).

    Requests ``GET /events?id=<event_id>``. The endpoint validates ``id`` as a
    single integer, so comma-separated lists are rejected with HTTP 422 —
    refresh passes therefore fetch events one at a time (a bounded thread pool
    keeps several in flight, §10). The response document has the same shape as
    a keyset page entry, including its nested markets, which may have been
    added or changed since this event was first enumerated (§8 step 4: markets
    can be added after the first pass), so re-derivation starts from fresh
    metadata rather than cached token ids.

    Args:
        event_id: Gamma event id to fetch (as stored in ``state.json`` or as
            the stem of a cached game file name).
        network_retry_budget_s: Wall-clock budget in seconds for network-layer
            retries of this request; ``0`` retries indefinitely (spec 002 §7).
        rate_limiters: Shared per-endpoint limiters for this run; ``None``
            uses the process-wide defaults (spec 002 §8). Refresh-by-id
            requests hit Gamma ``/events`` and so share its limiter with
            keyset pages (§8).
        connection_cache: Per-thread keep-alive connection cache for this
            run; ``None`` uses the process-wide defaults (spec 002 §9).

    Returns:
        The decoded :class:`schema.GammaEvent` for ``event_id``.

    Raises:
        FetchError: When the request fails, the payload is malformed, or no
            event with that id exists any more.
    """
    url = f"{GAMMA_EVENTS_BY_ID_URL}?id={urllib.parse.quote(str(event_id), safe='')}"
    logger.debug("GET {}", url)
    raw = http_get_bytes(
        url,
        network_retry_budget_s=network_retry_budget_s,
        rate_limiters=rate_limiters,
        connection_cache=connection_cache,
    )
    try:
        events = msgspec.json.decode(raw, type=list[schema.GammaEvent], strict=False)
    except (msgspec.ValidationError, ValueError) as exc:
        raise FetchError(
            f"malformed Gamma event-by-id payload for {event_id}: {exc}",
            code=ERROR_CODE_MALFORMED_PAYLOAD,
        ) from exc
    if not events:
        raise FetchError(f"Gamma returned no event with id {event_id}")
    return events[0]


def _read_game_file_status(path: Path) -> schema.GameStatus | None:
    """Return the ``status`` stored in one cached game file, or ``None``.

    A missing, unreadable, or corrupt file yields ``None``: callers treat that
    as "must reprocess" rather than a fatal error (§10), so a damaged cache
    entry is simply rebuilt on the next run instead of being silently skipped.

    Args:
        path: Path of a ``games/<event_id>.json`` snapshot to inspect.

    Returns:
        The persisted :data:`schema.GameStatus`, or ``None`` when the file is
        absent, unreadable, or cannot be decoded as a game snapshot.
    """
    if not path.exists():
        return None
    try:
        raw = path.read_bytes()
    except OSError as exc:
        logger.warning("could not read game file {}: {}", path, exc)
        return None
    try:
        return msgspec.json.decode(raw, type=schema.Game, strict=False).status
    except (msgspec.ValidationError, ValueError) as exc:
        logger.warning("corrupt game file {}: {}", path, exc)
        return None


def _log_game_file_summary(cache_dir: Path) -> None:
    """Log complete/incomplete totals across every cached game snapshot (T8).

    Inspects ``games/<event_id>.json`` produced by earlier and current passes
    and reports how many games are complete — all three lines carry ids, a
    resolution, and a start price (§7.3 field rules) — how many are still
    incomplete, and how many files could not be read or decoded (those get
    rebuilt on the next run anyway, §8 step 4).

    Args:
        cache_dir: Cache directory holding the ``games/`` subdirectory. A
            missing directory is logged at debug level and nothing is counted.

    """
    games_dir = cache_dir / GAMES_DIR_NAME
    if not games_dir.is_dir():
        logger.debug("game summary: no {} directory yet in {}", games_dir, cache_dir)
        return
    complete = 0
    incomplete = 0
    unreadable = 0
    for path in sorted(games_dir.glob("*.json")):
        status = _read_game_file_status(path)
        if status == "complete":
            complete += 1
        elif status is not None:
            incomplete += 1
        else:  # unreadable or corrupt; the next run rebuilds it (§8 step 4)
            unreadable += 1
    logger.info(
        "game snapshot summary: {} complete, {} incomplete, {} unreadable of {} file(s)",
        complete,
        incomplete,
        unreadable,
        complete + incomplete + unreadable,
    )


def _is_complete_cached_game(cache_dir: Path, event_id: str) -> bool:
    """Return whether ``event_id`` is already backed by a complete game file.

    Default enumeration runs skip such events (§8 step 3: only ids not backed
    by a ``complete`` file are processed; §9: repeated runs are idempotent
    without ``--refresh``). Refresh passes select candidates themselves and
    never consult this predicate.

    Args:
        cache_dir: Cache directory holding the ``games/`` subdirectory.
        event_id: Gamma event id to check.

    Returns:
        ``True`` when the cached snapshot's status is ``"complete"``; ``False``
        when no file exists or it is unreadable, corrupt, or incomplete.
    """
    path = cache_dir / GAMES_DIR_NAME / f"{event_id}.json"
    return _read_game_file_status(path) == "complete"


def collect_refresh_candidate_ids(
    cache_dir: Path, refresh_all_games: bool
) -> list[str]:
    """Return the event ids a refresh pass should reprocess (§8 steps 4–5).

    Scans ``games/*.json`` (temporary files excluded by the glob).
    ``refresh_all_games=False`` (``--refresh-fails``) keeps every cached game
    whose status is not ``"complete"``; ``True`` (``--refresh``) keeps all of
    them regardless of status (§8 step 5). Files that cannot be read or decoded
    also count as candidates — their rewrite rebuilds them anyway — so damaged
    cache entries are never silently skipped. Ids come back sorted, keeping
    parallel execution order deterministic (§11).

    Args:
        cache_dir: Cache directory holding the ``games/`` subdirectory.
        refresh_all_games: Whether to reprocess every cached game (``--refresh``)
            or only incomplete ones (``--refresh-fails``).

    Returns:
        Sorted event ids selected for the refresh pass, possibly empty when no
        cache directory exists yet.
    """
    games_dir = cache_dir / GAMES_DIR_NAME
    candidates: list[str] = []
    for path in sorted(games_dir.glob("*.json")):
        status = _read_game_file_status(path)
        if refresh_all_games or status != "complete":
            candidates.append(path.stem)
    return candidates


def _process_events_in_parallel(
    events: list[schema.GammaEvent],
    cache_dir: Path,
    dry_run: bool,
    concurrency: int,
    network_retry_budget_s: float = DEFAULT_NETWORK_RETRY_BUDGET_S,
    rate_limiters: _EndpointRateLimiters | None = None,
    connection_cache: _ThreadedConnectionCache | None = None,
) -> None:
    """Process one page's events with a bounded thread pool (§10).

    Spec §8 step 2.3 requires a page's events to finish before the next page is
    requested; this does that while keeping at most ``concurrency`` in-flight
    per-event requests (default :data:`DEFAULT_CONCURRENCY`, §5). Each task owns
    its own game object and output file, so no state is shared between workers.
    Retry policy lives in :func:`http_get_bytes` (§10); an unrecoverable task
    error propagates once all in-flight work has finished, letting ``main``
    report a fatal cache I/O problem (§10).

    Args:
        events: The page's events to parse, start-price, and persist.
        cache_dir: Cache directory holding ``games/``.
        dry_run: Whether disk writes are disabled (spec §11).
        concurrency: Number of in-flight per-event requests; clamped to the
            number of events.
        network_retry_budget_s: Wall-clock budget in seconds for network-layer
            retries of each per-event request; ``0`` retries indefinitely
            (spec 002 §7).
        rate_limiters: Shared per-endpoint limiters for this run, passed to
            every worker so the limits bind across the pool; ``None`` uses
            the process-wide defaults (spec 002 §8).
        connection_cache: Per-thread keep-alive connection cache for this
            run, passed to every worker so each reuses its own connections
            across the events it processes; ``None`` uses the process-wide
            defaults (spec 002 §9).

    """
    if not events:
        return
    workers = max(1, min(concurrency, len(events)))
    logger.debug("processing {} event(s) with {} worker(s)", len(events), workers)
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [
            executor.submit(
                process_enumerated_event,
                event,
                cache_dir,
                dry_run,
                network_retry_budget_s=network_retry_budget_s,
                rate_limiters=rate_limiters,
                connection_cache=connection_cache,
            )
            for event in events
        ]
        for future in as_completed(futures):
            future.result()  # re-raise task errors so main can report them


def _reprocess_event_by_id(
    event_id: str,
    cache_dir: Path,
    dry_run: bool,
    network_retry_budget_s: float = DEFAULT_NETWORK_RETRY_BUDGET_S,
    rate_limiters: _EndpointRateLimiters | None = None,
    connection_cache: _ThreadedConnectionCache | None = None,
) -> tuple[str, schema.Game | None]:
    """Fetch one cached game's fresh metadata and reprocess it (§8 step 4).

    The full Gamma event document is fetched **by id** — not the cached token
    ids or markets stored in the previous snapshot — then reparsed, start-
    priced, and rewritten atomically exactly like a normal run (T3–T5). A
    metadata fetch failure (event gone from Gamma, malformed payload) is
    logged per event and never aborts the pass (§10); only fatal cache I/O
    errors escape.

    Args:
        event_id: Gamma event id of a cached game to rebuild.
        cache_dir: Cache directory holding ``games/``.
        dry_run: Whether disk writes are disabled (spec §11).
        network_retry_budget_s: Wall-clock budget in seconds for network-layer
            retries of this event's requests; ``0`` retries indefinitely
            (spec 002 §7).
        rate_limiters: Shared per-endpoint limiters for this run; ``None``
            uses the process-wide defaults (spec 002 §8).
        connection_cache: Per-thread keep-alive connection cache for this
            run; ``None`` uses the process-wide defaults (spec 002 §9).

    Returns:
        ``(event_id, game)`` where ``game`` is the reprocessed snapshot or
        ``None`` when its metadata could not be re-fetched.
    """
    try:
        event = fetch_event_by_id(
            event_id,
            network_retry_budget_s=network_retry_budget_s,
            rate_limiters=rate_limiters,
            connection_cache=connection_cache,
        )
    except FetchError as exc:
        logger.warning(
            "refresh: could not re-fetch metadata for event {}: {}", event_id, exc
        )
        return (event_id, None)
    return (
        event_id,
        process_enumerated_event(
            event,
            cache_dir,
            dry_run,
            network_retry_budget_s=network_retry_budget_s,
            rate_limiters=rate_limiters,
            connection_cache=connection_cache,
        ),
    )


def run_refresh_pass(
    cache_dir: Path,
    refresh_all_games: bool,
    dry_run: bool,
    concurrency: int = DEFAULT_CONCURRENCY,
    network_retry_budget_s: float = DEFAULT_NETWORK_RETRY_BUDGET_S,
    rate_limiters: _EndpointRateLimiters | None = None,
    connection_cache: _ThreadedConnectionCache | None = None,
) -> None:
    """Reprocess cached games from fresh metadata fetched by id (§8 steps 4–5).

    This is the ``--refresh`` / ``--refresh-fails`` path. It never walks the
    Gamma keyset — normal enumeration (:func:`enumerate_events`) picks up newly
    listed events on its own runs, while this pass rebuilds whatever the cache
    already holds. Candidate selection is deterministic (sorted ids): with
    ``refresh_all_games=False`` (``--refresh-fails``) every cached game whose
    status is not ``"complete"`` is reprocessed; with ``True`` (``--refresh``)
    all of them are, regardless of status (§8 step 5).

    Args:
        cache_dir: Cache directory holding ``state.json`` and ``games/``.
        refresh_all_games: Whether to reprocess every cached game (``--refresh``)
            or only incomplete ones (``--refresh-fails``).
        dry_run: Whether disk writes are disabled (spec §11); metadata is still
            fetched so log output reflects a real refresh run.
        concurrency: Number of in-flight per-event requests; clamped to the
            candidate count.
        network_retry_budget_s: Wall-clock budget in seconds for network-layer
            retries of each request; ``0`` retries indefinitely (spec 002 §7).
        rate_limiters: Shared per-endpoint limiters for this run, passed to
            every worker so refresh-by-id and start-price requests are paced
            together; ``None`` uses the process-wide defaults (spec 002 §8).
        connection_cache: Per-thread keep-alive connection cache for this
            run, passed to every worker so each reuses its own connections
            across the events it reprocesses; ``None`` uses the process-wide
            defaults (spec 002 §9).

    Raises:
        FetchError: Only for fatal cache-directory I/O while persisting a game;
            per-event metadata misses are logged and the pass continues with
            the others (§10).
    """
    candidates = collect_refresh_candidate_ids(
        cache_dir, refresh_all_games=refresh_all_games
    )
    scope = "all cached games" if refresh_all_games else "incomplete cached games"
    if not candidates:
        logger.info("refresh mode ({}): nothing to reprocess", scope)
        return
    workers = max(1, min(concurrency, len(candidates)))
    logger.info(
        "refresh mode ({}): re-fetching {} event(s) by id with {} worker(s)",
        scope,
        len(candidates),
        workers,
    )
    reprocessed = 0
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [
            executor.submit(
                _reprocess_event_by_id,
                event_id,
                cache_dir,
                dry_run,
                network_retry_budget_s=network_retry_budget_s,
                rate_limiters=rate_limiters,
                connection_cache=connection_cache,
            )
            for event_id in candidates
        ]
        for future in as_completed(futures):
            _, game = future.result()
            if game is not None:
                reprocessed += 1
    logger.info(
        "refresh pass complete: {} of {} event(s) reprocessed",
        reprocessed,
        len(candidates),
    )


def enumerate_events(
    cache_dir: Path,
    max_events: int | None,
    dry_run: bool,
    concurrency: int = DEFAULT_CONCURRENCY,
    network_retry_budget_s: float = DEFAULT_NETWORK_RETRY_BUDGET_S,
    rate_limiters: _EndpointRateLimiters | None = None,
    connection_cache: _ThreadedConnectionCache | None = None,
) -> int:
    """Enumerate soccer events with resumable keyset pagination.

    Follows spec §8 steps 1–2: resume from the persisted cursor when present,
    fetch pages until enumeration is complete or ``max_events`` is reached,
    append every discovered event id to the state, and persist the new cursor
    atomically after each page (§7.2). Each event on a page is then processed —
    parsed and logged (T3) and, outside dry runs, start prices fetched and its
    game file written (T4) — before the next page is requested (§8 step 2.3).
    Events backed by complete game files are skipped (§8 step 3, §9); refresh
    passes (:func:`run_refresh_pass`) target cached games directly instead and
    never walk the keyset here. Per-page processing runs in a thread pool of at
    most ``concurrency`` in-flight requests (§10).

    When ``--max-events N`` is set, pages are requested at that size (capped
    at 50) so the stored cursor points exactly past the last counted event —
    nothing is silently skipped on resume. Gamma's keyset cursor encodes a
    position in the ordered event set and is independent of ``limit``, so
    resuming with a different page size later remains correct.

    Args:
        cache_dir: Cache directory containing ``state.json``.
        max_events: Cap on events enumerated in this run, or ``None`` for no
            cap.
        dry_run: Whether disk writes are disabled (spec §11). Enumerated events
            are only parsed and logged; start-price reads and game files are
            skipped so the T2 guarantee "no game files written" still holds.
        concurrency: Number of in-flight per-event requests per page
            (:data:`DEFAULT_CONCURRENCY`); clamped to the events on the page.
        network_retry_budget_s: Wall-clock budget in seconds for network-layer
            retries of each request; ``0`` retries indefinitely (spec 002 §7).
        rate_limiters: Shared per-endpoint limiters for this run; ``None``
            uses the process-wide defaults (spec 002 §8). The same instance
            paces keyset pages and every per-event worker request.
        connection_cache: Per-thread keep-alive connection cache for this
            run; ``None`` uses the process-wide defaults (spec 002 §9). The
            same instance gives the main thread's page fetches and every
            worker thread their own reusable connections.

    Returns:
        The number of events counted toward the run's cap in this run.
        ``0`` is returned when enumeration was already complete. Decoded
        events are processed page by page and not retained (spec 002 §10);
        only the count — plus the event ids persisted in state — survives
        the walk, so memory does not grow with the number of events walked.

    Raises:
        FetchError: On network or state-file failure.

    """
    state = load_state(cache_dir)

    if state.enumeration_complete:
        logger.info(
            "enumeration already complete; {} event id(s) stored in state",
            len(state.event_ids),
        )
        return 0

    page_size = PAGE_SIZE if max_events is None else min(PAGE_SIZE, max_events)
    remaining_cap = max_events  # ``None`` means no cap
    walked_count = 0

    if dry_run:
        logger.debug("dry run: enumeration only; no game files will be written")

    while True:
        page = fetch_events_page(
            state.next_cursor,
            page_size,
            network_retry_budget_s=network_retry_budget_s,
            rate_limiters=rate_limiters,
            connection_cache=connection_cache,
        )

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
        page_events = page.events[:take]
        walked_count += take
        to_process = [
            event
            for event in page_events
            if not _is_complete_cached_game(cache_dir, event.id)
        ]
        skipped_count = len(page_events) - len(to_process)
        if skipped_count:
            logger.info(
                "page: skipping {} already-complete game file(s)", skipped_count
            )
        _process_events_in_parallel(
            to_process,
            cache_dir,
            dry_run,
            concurrency,
            network_retry_budget_s=network_retry_budget_s,
            rate_limiters=rate_limiters,
            connection_cache=connection_cache,
        )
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
        walked_count,
        len(state.event_ids),
    )
    return walked_count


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


def _non_negative_int(value: str) -> int:
    """Parse a command-line argument as a non-negative integer.

    Args:
        value: The raw argument string.

    Returns:
        The parsed value, which must be at least 0.

    Raises:
        argparse.ArgumentTypeError: When the value is not an integer >= 0.

    """
    parsed = int(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError(f"{value} must be >= 0")
    return parsed


def _rate_limit_factor(value: str) -> float:
    """Parse a command-line argument as a rate-limit factor in ``(0, 1]``.

    Args:
        value: The raw argument string.

    Returns:
        The parsed factor, which satisfies ``0 < value <= 1``
        (spec 002 §8, §11).

    Raises:
        argparse.ArgumentTypeError: When the value is not a float in
            ``(0, 1]``.

    """
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"{value} must be a float in (0, 1]") from exc
    if not 0 < parsed <= 1:
        raise argparse.ArgumentTypeError(f"{value} must be in (0, 1]")
    return parsed


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments (spec §11).

    Flag precedence is deterministic (§8 steps 3–5): with no refresh flag the
    run enumerates and processes each event it finds, skipping events backed by
    complete game files; ``--refresh-fails`` reprocesses only incomplete cached
    games from metadata fetched by id; ``--refresh`` reprocesses every cached
    game regardless of status. Refresh mode never walks the keyset in the same
    run. When both ``--refresh`` and ``--refresh-fails`` are given,
    ``--refresh`` wins because it is a strict superset; ``main`` logs this once.

    Args:
        argv: Argument list to parse; defaults to ``sys.argv[1:]``.

    Returns:
        The parsed namespace with ``cache_dir``, ``max_events``, ``dry_run``,
        ``concurrency``, ``network_retry_budget``, ``rate_limit_factor``,
        ``refresh``, and ``refresh_fails`` attributes.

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
    parser.add_argument(
        "--concurrency",
        type=_positive_int,
        default=DEFAULT_CONCURRENCY,
        metavar="N",
        help=f"Number of in-flight per-event requests (default: {DEFAULT_CONCURRENCY}).",
    )
    parser.add_argument(
        "--network-retry-budget",
        type=_non_negative_int,
        default=DEFAULT_NETWORK_RETRY_BUDGET_S,
        metavar="SECONDS",
        help="Wall-clock budget in seconds for retrying network-layer failures "
        f"per request; 0 retries indefinitely (default: {DEFAULT_NETWORK_RETRY_BUDGET_S}).",
    )
    parser.add_argument(
        "--rate-limit-factor",
        type=_rate_limit_factor,
        default=DEFAULT_RATE_LIMIT_FACTOR,
        metavar="F",
        help="Fraction of the documented per-endpoint rate limits to use, in "
        f"(0, 1]; 1.0 is the documented limit (default: {DEFAULT_RATE_LIMIT_FACTOR}).",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Reprocess every cached game regardless of status by re-fetching each "
        "event's metadata from Gamma by id. Takes precedence over --refresh-fails.",
    )
    parser.add_argument(
        "--refresh-fails",
        action="store_true",
        help="Reprocess only incomplete cached games, re-fetching their event "
        "metadata from Gamma by id (markets may have been added since).",
    )
    return parser.parse_args(argv)


def main() -> int:
    """CLI entry point: run the requested mode and report the outcome.

    Without refresh flags the run walks the Gamma keyset and processes each
    event it finds, skipping events backed by complete game files (§8 step 3).
    With ``--refresh`` or ``--refresh-fails`` the enumeration walk is skipped
    entirely and cached games are rebuilt from fresh metadata fetched by id
    (§8 steps 4–5); when both flags are given ``--refresh`` wins, as documented
    in :func:`parse_args`. One :class:`_EndpointRateLimiters` built from
    ``--rate-limit-factor`` is shared by every worker in either mode
    (spec 002 §8), and so is one :class:`_ThreadedConnectionCache` whose
    per-thread connections give every worker keep-alive reuse without ever
    sharing a connection across threads (spec 002 §9).

    On success outside ``--dry-run`` the cached game snapshots' totals are
    logged as one summary line: complete, incomplete, unreadable (T8, spec
    §14).

    Returns:
        ``0`` on success, ``1`` on a fatal fetch or state error. Only fatal
        errors (unwritable cache directory, corrupt state file) exit non-zero;
        transient network failures are retried inside the request helpers
        until the per-request ``--network-retry-budget`` is spent, and
        per-event metadata misses during a refresh pass are logged instead
        (§10; spec 002 §7).

    """
    args = parse_args()
    cache_dir = Path(args.cache_dir)
    rate_limiters = _EndpointRateLimiters(rate_limit_factor=args.rate_limit_factor)
    connection_cache = _ThreadedConnectionCache()
    logger.info(
        "keep-alive: one connection per thread per host (debug logs show reuse)"
    )
    logger.info(
        "rate limiter: factor={} gamma /events min interval={:.4f}s, "
        "data-api /v2/prices-history min interval={:.4f}s",
        rate_limiters.rate_limit_factor,
        rate_limiters.gamma.interval_s,
        rate_limiters.data.interval_s,
    )
    try:
        refresh_mode = args.refresh or args.refresh_fails
        if refresh_mode and args.refresh and args.refresh_fails:
            logger.info(
                "both --refresh and --refresh-fails given; --refresh takes precedence"
            )
        if refresh_mode:
            run_refresh_pass(
                cache_dir,
                refresh_all_games=args.refresh,
                dry_run=args.dry_run,
                concurrency=args.concurrency,
                network_retry_budget_s=args.network_retry_budget,
                rate_limiters=rate_limiters,
                connection_cache=connection_cache,
            )
        else:
            enumerate_events(
                cache_dir,
                args.max_events,
                args.dry_run,
                concurrency=args.concurrency,
                network_retry_budget_s=args.network_retry_budget,
                rate_limiters=rate_limiters,
                connection_cache=connection_cache,
            )
        if not args.dry_run:
            _log_game_file_summary(cache_dir)  # T8: report the run's totals
    except FetchError as exc:
        suffix = f" ({exc.code})" if exc.code is not None else ""
        logger.error("fatal fetch error{}: {}", suffix, exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
