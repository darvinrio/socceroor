"""Schemas for Polymarket soccer moneyline snapshots (spec 001).

This module holds every ``msgspec`` Struct used by the project:

* **Output contract** (§7 of ``spec/001-matchlines.md``): :class:`State` for the
  resumable enumeration cursor and :class:`Game`, :class:`Line`,
  :class:`StartPrice` for the per-game JSON snapshots written under
  ``data/cache/polymarket/games/``.
* **API response projections** (§6 of the spec): minimal typed shapes for the
  payloads consumed by the fetcher — Gamma keyset events, Gamma markets, and
  Data API v2 ``prices-history`` points. Only the fields the pipeline reads are
  declared; unknown keys in live responses are ignored at decode time
  (decoding is performed with ``strict=False``).

All timestamps are ISO 8601 UTC strings (e.g. ``"2026-12-05T00:00:00Z"``) so
they round-trip exactly as written in the output contract examples. Kickoff
epoch seconds, when needed, are derived by the fetcher from these strings.

"""

from __future__ import annotations

from typing import Literal

import msgspec

LineKey = Literal["home", "away", "draw"]
"""Key identifying one of the three moneyline lines of a game."""

LineResolution = Literal["won", "lost", "pending"]
"""Outcome of one moneyline line for a game.

``"won"`` when the Yes token paid out as 1, ``"lost"`` when it paid out as 0,
and ``"pending"`` while the market is unresolved or its data is missing.
"""

GameStatus = Literal["complete", "incomplete"]
"""Overall completeness of a game snapshot.

``"complete"`` only when all three lines have ids, a resolution, and a start
price; anything else is ``"incomplete"``.
"""


class StartPrice(msgspec.Struct):
    """Point-in-time kickoff price for one moneyline outcome.

    Fetched via the Data API v2 ``prices-history`` endpoint with an ``as_of``
    set to the game's kickoff instant.

    Attributes:
        price: Implied probability of the Yes token in ``[0, 1]``.
        timestamp: Epoch seconds of the observation that produced this price.
        resolution_seconds: Bucket width the price was observed in; ``0`` for
            an exact tick, otherwise the coarser permanent bucket (e.g. ``300``).

    """

    price: float
    timestamp: int
    resolution_seconds: int


class Line(msgspec.Struct):
    """One moneyline outcome (home win, away win, or draw) of a game.

    Attributes:
        market_id: Gamma market id, or ``None`` when no matching market exists.
        token_id: CLOB token id of the line's Yes outcome, or ``None``.
        resolution: Final result of this line for the game.
        resolution_status: Gamma ``umaResolutionStatus`` verbatim (e.g.
            ``"resolved"``), or ``None`` when unknown.
        closed_time: Gamma market ``closedTime`` verbatim (format
            ``"YYYY-MM-DD HH:MM:SS+00"``), or ``None`` when unknown.
        start_price: Price at kickoff, or ``None`` when no data was returned
            or the request failed.
        error: Short machine-readable code for a failed request (e.g.
            ``"http_429_exhausted"``, ``"http_400"``), otherwise ``None``.

    """

    market_id: str | None = None
    token_id: str | None = None
    resolution: LineResolution = "pending"
    resolution_status: str | None = None
    closed_time: str | None = None
    start_price: StartPrice | None = None
    error: str | None = None


class Game(msgspec.Struct):
    """Snapshot of one soccer event, written to ``games/<event_id>.json``.

    Attributes:
        event_id: Gamma event id (also the file's name).
        slug: Gamma event slug, or ``None`` when missing.
        title: Event title verbatim from Gamma.
        home: Home team parsed from the ``"A vs. B"`` title pattern, or
            ``None`` when the title cannot be parsed.
        away: Away team parsed from the ``"A vs. B"`` title pattern, or
            ``None`` when the title cannot be parsed.
        kickoff: Kickoff in ISO 8601 UTC, derived from market ``gameStartTime``,
            then event ``startTime``, then ``eventDate`` (date only, see notes);
            or ``None`` when no source is available.
        score: Event score as Gamma reports it (e.g. ``"2-0"``), or ``None``.
        ended: Whether the event has ended.
        finished_timestamp: When the game finished in ISO 8601 UTC, or ``None``.
        lines: Exactly one entry per ``home``, ``away``, and ``draw`` line.
        status: ``"complete"`` when all three lines are resolved with start
            prices, otherwise ``"incomplete"``.
        notes: Human-readable anomaly explanations (missing draw market,
            date-only kickoff, empty ``as_of`` data, unresolved game, ...).
        fetched_at: UTC timestamp of the write.

    """

    event_id: str
    slug: str | None = None
    title: str | None = None
    home: str | None = None
    away: str | None = None
    kickoff: str | None = None
    score: str | None = None
    ended: bool = False
    finished_timestamp: str | None = None
    lines: dict[LineKey, Line] = msgspec.field(default_factory=dict)
    status: GameStatus = "incomplete"
    notes: list[str] = msgspec.field(default_factory=list)
    fetched_at: str | None = None


class State(msgspec.Struct):
    """Resumable enumeration cursor persisted at ``state.json``.

    Written atomically (``tmp`` then ``os.replace``) after every Gamma page so
    an interrupted run resumes where it left off.

    Attributes:
        version: Schema version, currently ``1``.
        enumeration_complete: ``True`` once the keyset walk exhausted its
            cursor; later runs then iterate ``event_ids`` instead.
        next_cursor: Opaque Gamma keyset cursor to resume from, or ``None``.
        event_ids: Gamma event ids discovered so far, in enumeration order.
        updated_at: ISO 8601 UTC timestamp of the last write.

    """

    version: int = 1
    enumeration_complete: bool = False
    next_cursor: str | None = None
    event_ids: list[str] = msgspec.field(default_factory=list)
    updated_at: str | None = None


# ---------------------------------------------------------------------------
# Gamma API response projections (spec §6.1, §8)
# ---------------------------------------------------------------------------


class GammaEventsPage(msgspec.Struct):
    """One page of the Gamma ``/events/keyset`` response.

    Attributes:
        events: Events on this page; empty when none matched.
        next_cursor: Opaque keyset cursor for the next page, ``None`` on the
            last page (the field is omitted entirely by the API there).

    """

    events: list[GammaEvent] = msgspec.field(default_factory=list)
    next_cursor: str | None = None


class GammaEvent(msgspec.Struct):
    """A soccer event from the Gamma API, projected to the fields we read.

    Gamma sends most keys in camelCase; ``msgspec.field(name=...)`` maps those
    onto snake_case attributes here. These structs are decode-only.

    Attributes:
        id: Event id (string).
        slug: Event slug, or ``None``.
        title: Event title; home/away are parsed from its ``"A vs. B"`` part.
        event_date: Date-only kickoff fallback (assume 00:00 UTC), or ``None``.
        start_time: ISO 8601 kickoff fallback, or ``None``.
        score: Score string as Gamma reports it (e.g. ``"2-0"``), or ``None``.
        ended: Whether the game has ended; ``None`` when unknown.
        finished_timestamp: When the game finished in ISO 8601, or ``None``.
        game_status: Gamma's live game status string, or ``None``.
        markets: All markets attached to the event (mixed sports market types).

    """

    id: str
    slug: str | None = None
    title: str | None = None
    event_date: str | None = msgspec.field(default=None, name="eventDate")
    start_time: str | None = msgspec.field(default=None, name="startTime")
    score: str | None = None
    ended: bool | None = None
    finished_timestamp: str | None = msgspec.field(
        default=None, name="finishedTimestamp"
    )
    game_status: str | None = msgspec.field(default=None, name="gameStatus")
    markets: list[GammaMarket] = msgspec.field(default_factory=list)


class GammaMarket(msgspec.Struct):
    """A market nested inside a Gamma event, projected to the fields we read.

    Gamma sends most keys in camelCase; ``msgspec.field(name=...)`` maps those
    onto snake_case attributes here. These structs are decode-only.

    Attributes:
        id: Market id (string).
        question: Moneyline questions look like ``"Will <team> win on <date>?"``
            or ``"Will <team A> vs. <team B> end in a draw?"``.
        outcomes: JSON-encoded array of outcome labels (e.g. ``["Yes", "No"]``).
        outcome_prices: JSON-encoded numeric prices aligned with ``outcomes``;
            for a resolved moneyline market the Yes price is ``1`` (win) or
            ``0`` (loss).
        clob_token_ids: JSON-encoded array of CLOB token ids aligned with
            ``outcomes``.
        sports_market_type: ``"moneyline"`` identifies the markets we map to
            lines; other values are out of scope for this project.
        game_start_time: Market-level kickoff in format
            ``"YYYY-MM-DD HH:MM:SS+00"`` (highest-priority kickoff source),
            or ``None``.
        closed_time: When the market closed (format as above), or ``None``.
        uma_resolution_status: `"proposed"`, `"pending"`, `"approved"`, or
            `"resolved"`; only `"resolved"` counts as resolved here, or
            ``None`` when unknown.
        closed: Whether the market is closed; ``None`` when unknown.

    """

    id: str
    question: str | None = None
    outcomes: str | None = None
    outcome_prices: str | None = msgspec.field(default=None, name="outcomePrices")
    clob_token_ids: str | None = msgspec.field(default=None, name="clobTokenIds")
    sports_market_type: str | None = msgspec.field(
        default=None, name="sportsMarketType"
    )
    game_start_time: str | None = msgspec.field(default=None, name="gameStartTime")
    closed_time: str | None = msgspec.field(default=None, name="closedTime")
    uma_resolution_status: str | None = msgspec.field(
        default=None, name="umaResolutionStatus"
    )
    closed: bool | None = None


# ---------------------------------------------------------------------------
# Data API v2 response projections (spec §6.2)
# ---------------------------------------------------------------------------


class PricePoint(msgspec.Struct):
    """One observation from the Data API v2 ``/v2/prices-history`` response.

    Attributes:
        timestamp: Epoch seconds of the observation (never the requested
            instant).
        price: Price in ``[0, 1]`` for this outcome token.
        resolution_seconds: Width of the window the price was observed in;
            ``0`` for an exact tick, otherwise the bucket width.

    """

    timestamp: int
    price: float
    resolution_seconds: int


class Pagination(msgspec.Struct):
    """Pagination envelope of a Data API v2 response.

    Attributes:
        has_more: Exact whether another page exists; ``False`` for this
            project's single-point ``as_of`` reads.
        limit: Page size the response was served with.
        offset: Running item offset, purely cosmetic here.
        next_cursor: Cursor for the next page, ``None`` on the last page.

    """

    has_more: bool = False
    limit: int = 0
    offset: int = 0
    next_cursor: str | None = None


class PricesHistoryPage(msgspec.Struct):
    """One page of a Data API v2 ``/v2/prices-history`` response.

    Attributes:
        data: Price points on this page; empty when no observation exists at or
            before the requested ``as_of`` instant (treated as a missing start
            price, not an error).
        pagination: Paging envelope, or ``None`` if omitted.

    """

    data: list[PricePoint] = msgspec.field(default_factory=list)
    pagination: Pagination | None = None
