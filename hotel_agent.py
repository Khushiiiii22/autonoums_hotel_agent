#!/usr/bin/env python3
"""Hotel-management agent for the Azzurro Hotels API.

Polls GET /status, /rooms, /bookings, and /events?after=..., maintains an
authoritative event-driven state (so stale hourly booking snapshots never
override newer events), and schedules room assignments, cleaning, repairs,
and guest message replies using hotel_time deadlines.

Safety guarantees:
- Reads HOTEL_KEY from local .env / environment and never prints or logs it.
- Enforces strictly below 5 HTTP requests per second.
- Never blindly retries POST requests whose outcome may be ambiguous.
- Never starts a practice or final day automatically.
- Uses hotel_time (not wall-clock time) for all deadlines and job durations.
"""

from __future__ import annotations

import argparse
import collections
import dataclasses
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import enum
import itertools
import json
import logging
import os
from pathlib import Path
import queue
import re
import signal
import sys
import threading
import time
from typing import Any, Callable, Optional

from dotenv import load_dotenv
import requests


# ---------------------------------------------------------------------------
# Constants & Domain Rules
# ---------------------------------------------------------------------------

DEFAULT_BASE_URL = "https://ai-interview.azzurrohotels.com/api/hotel/v1"
DEFAULT_MAX_REQUESTS_PER_SECOND = 4.0  # Strictly below 5 req/s
HARD_MAX_REQUESTS_PER_SECOND = 4.9

ROOM_SIZE_RANK: dict[str, int] = {
    "single": 1,
    "double": 2,
    "family": 3,
}

VALID_TOPICS: tuple[str, ...] = (
    "room_problem",
    "noise",
    "late_arrival",
    "early_checkin",
    "refund",
    "lost_property",
    "safety",
    "question",
)

ESCALATE_TOPICS: frozenset[str] = frozenset({"refund", "safety"})

CLEANING_CAPACITY = 2
CLEANING_DURATION_MIN = 30.0
CLEANING_DEADLINE_MIN = 240.0  # 4 hotel hours

REPAIR_CAPACITY = 1
REPAIR_DURATION_MIN = 45.0
REPAIR_DEADLINE_MIN = 120.0  # 2 hotel hours

MESSAGE_DEADLINE_MIN = 120.0  # 2 hotel hours
SAFETY_MESSAGE_DEADLINE_MIN = 30.0  # 30 hotel minutes

DAY_ENDED_STATUSES: frozenset[str] = frozenset(
    {"ended", "finished", "completed", "complete", "day_ended", "closed", "stopped", "done", "game_over"}
)

OCCUPIED_ROOM_STATUSES: frozenset[str] = frozenset({"occupied", "in_house", "checked_in", "staying"})
DIRTY_ROOM_STATUSES: frozenset[str] = frozenset({"dirty", "needs_cleaning", "unclean", "vacant_dirty"})
CLEANING_ROOM_STATUSES: frozenset[str] = frozenset({"cleaning", "in_cleaning", "being_cleaned"})
OUT_OF_SERVICE_STATUSES: frozenset[str] = frozenset(
    {"out_of_service", "oos", "maintenance", "repair", "broken", "unavailable", "blocked"}
)

CANCELLED_BOOKING_STATUSES: frozenset[str] = frozenset({"cancelled", "canceled", "no_show", "noshow"})
CHECKED_OUT_BOOKING_STATUSES: frozenset[str] = frozenset({"checked_out", "departed", "completed", "past"})
CHECKED_IN_BOOKING_STATUSES: frozenset[str] = frozenset({"checked_in", "in_house", "staying", "occupied"})
ARRIVING_BOOKING_STATUSES: frozenset[str] = frozenset(
    {"arriving", "arrived", "waiting", "waiting_room", "pending_room", "check_in_pending", "due_in"}
)

RESOLVED_REPAIR_STATUSES: frozenset[str] = frozenset(
    {"completed", "complete", "resolved", "fixed", "done", "closed"}
)
ACTIVE_REPAIR_STATUSES: frozenset[str] = frozenset(
    {"in_progress", "dispatched", "assigned", "working", "scheduled"}
)


# ---------------------------------------------------------------------------
# Logging & Secret Redaction
# ---------------------------------------------------------------------------

_BEARER_RE = re.compile(r"(Bearer\s+)[^\s\"',;]+", re.IGNORECASE)


class SecretRedactingFilter(logging.Filter):
    """Scrub API keys and Bearer tokens from every log record."""

    def __init__(self, secret: str = "") -> None:
        super().__init__()
        self._secret = secret

    def _redact(self, text: str) -> str:
        if self._secret and self._secret in text:
            text = text.replace(self._secret, "[REDACTED]")
        return _BEARER_RE.sub(r"\1[REDACTED]", text)

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
        except Exception:
            rendered = str(record.msg)
        redacted = self._redact(rendered)
        if redacted != rendered:
            record.msg = redacted
            record.args = ()
        if record.exc_info:
            exc_type, exc_val, exc_tb = record.exc_info
            if exc_val is not None:
                msg = str(exc_val)
                clean_msg = self._redact(msg)
                if clean_msg != msg:
                    record.msg = f"{record.msg} | exception={clean_msg}"
                    record.args = ()
                    record.exc_info = None
        return True


def configure_logging(log_file: Optional[Path], secret: str) -> logging.Logger:
    logger = logging.getLogger("hotel_agent")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    logger.propagate = False

    redactor = SecretRedactingFilter(secret=secret)
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S")

    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.INFO)
    console.setFormatter(fmt)
    console.addFilter(redactor)
    logger.addHandler(console)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        fh = logging.FileHandler(log_file, encoding="utf-8")
        fh.setLevel(logging.DEBUG)
        fh.setFormatter(fmt)
        fh.addFilter(redactor)
        logger.addHandler(fh)

    return logger


# ---------------------------------------------------------------------------
# Hotel Time Helpers (never use wall-clock time for deadlines!)
# ---------------------------------------------------------------------------

_TIME_ONLY_RE = re.compile(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?$")


def parse_hotel_time(value: Any, anchor: Optional[datetime] = None) -> Optional[datetime]:
    """Parse an API hotel_time timestamp into a timezone-aware UTC datetime."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        # Treat large values as epoch ms, smaller as epoch seconds.
        ts = float(value)
        if ts > 1e12:
            ts /= 1000.0
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return None
        match = _TIME_ONLY_RE.match(raw)
        if match:
            base = anchor if anchor is not None else datetime(2026, 1, 1, tzinfo=timezone.utc)
            if base.tzinfo is None:
                base = base.replace(tzinfo=timezone.utc)
            hh, mm, ss = int(match.group(1)), int(match.group(2)), int(match.group(3) or 0)
            return base.replace(hour=hh, minute=mm, second=ss, microsecond=0)
        normalized = raw.replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(normalized)
            return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return None


def hotel_minutes_between(start: Optional[datetime], end: Optional[datetime]) -> Optional[float]:
    if start is None or end is None:
        return None
    return (end - start).total_seconds() / 60.0


def add_hotel_minutes(dt: Optional[datetime], minutes: float) -> Optional[datetime]:
    if dt is None:
        return None
    return dt + timedelta(minutes=minutes)


def format_hotel_time(dt: Optional[datetime]) -> str:
    if dt is None:
        return "unknown"
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M")


# ---------------------------------------------------------------------------
# Rate Limiter (strictly < 5 req/s)
# ---------------------------------------------------------------------------

class RateLimiter:
    """Thread-safe minimum-spacing rate limiter."""

    def __init__(
        self,
        max_per_second: float = DEFAULT_MAX_REQUESTS_PER_SECOND,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_per_second <= 0 or max_per_second > HARD_MAX_REQUESTS_PER_SECOND:
            raise ValueError(
                f"max_per_second must be in (0, {HARD_MAX_REQUESTS_PER_SECOND}], got {max_per_second}"
            )
        self.min_interval = 1.0 / max_per_second
        self._sleep = sleep_fn
        self._clock = clock_fn
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    def acquire(self) -> None:
        with self._lock:
            now = self._clock()
            wait = self._next_allowed - now
            if wait > 0:
                self._sleep(wait)
                now = self._clock()
            self._next_allowed = now + self.min_interval


# ---------------------------------------------------------------------------
# API Routes & Client (Safe Error Handling & Ambiguous POST Classification)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class APIRoutes:
    """Centralized endpoint map so live route names can be adjusted in one place."""

    status: str = "/status"
    rooms: str = "/rooms"
    bookings: str = "/bookings"
    events: str = "/events"
    assign_room: str = "/bookings/{booking_id}/assign"
    clean_room: str = "/rooms/{room_id}/clean"
    dispatch_repair: str = "/repairs"
    reply_message: str = "/messages/{message_id}/reply"


class PostOutcome(enum.Enum):
    SUCCEEDED = "succeeded"
    FAILED_DEFINITIVE = "failed_definitive"
    AMBIGUOUS = "ambiguous"


@dataclass
class PostResult:
    outcome: PostOutcome
    status_code: Optional[int] = None
    data: Any = None
    error: str = ""
    retry_after: Optional[float] = None


class APIError(RuntimeError):
    def __init__(self, message: str, status_code: Optional[int] = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class HotelAPIClient:
    """HTTP client enforcing Bearer auth, <5 req/s rate limit, and safe POST handling."""

    def __init__(
        self,
        api_key: str,
        base_url: str = DEFAULT_BASE_URL,
        routes: Optional[APIRoutes] = None,
        rate_limiter: Optional[RateLimiter] = None,
        session: Optional[requests.Session] = None,
        timeout: tuple[float, float] = (5.0, 15.0),
        max_get_retries: int = 3,
        sleep_fn: Callable[[float], None] = time.sleep,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        if not api_key or not api_key.strip():
            raise ValueError("HOTEL_KEY is missing or empty.")
        self._api_key = api_key.strip()
        self.base_url = base_url.rstrip("/")
        self.routes = routes or APIRoutes()
        self.rate_limiter = rate_limiter or RateLimiter()
        self.session = session or requests.Session()
        self.timeout = timeout
        self.max_get_retries = max_get_retries
        self._sleep = sleep_fn
        self.logger = logger or logging.getLogger("hotel_agent")

    def __repr__(self) -> str:
        return f"HotelAPIClient(base_url={self.base_url!r})"

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._api_key}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }

    def _url(self, path: str) -> str:
        return f"{self.base_url}/{path.lstrip('/')}"

    def _parse_retry_after(self, response: requests.Response) -> Optional[float]:
        header = response.headers.get("Retry-After")
        if not header:
            return None
        try:
            return max(0.0, float(header))
        except ValueError:
            return None

    def get(self, path: str, params: Optional[dict[str, Any]] = None) -> Any:
        url = self._url(path)
        last_error: Optional[Exception] = None
        for attempt in range(1, self.max_get_retries + 1):
            self.rate_limiter.acquire()
            try:
                resp = self.session.get(url, headers=self._headers(), params=params, timeout=self.timeout)
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_error = exc
                backoff = min(4.0, 0.5 * (2 ** (attempt - 1)))
                self.logger.warning(
                    "GET %s transient error (attempt %d/%d): %s; retrying in %.2fs",
                    path,
                    attempt,
                    self.max_get_retries,
                    exc,
                    backoff,
                )
                if attempt < self.max_get_retries:
                    self._sleep(backoff)
                continue

            if resp.status_code == 429 or resp.status_code >= 500:
                retry_after = self._parse_retry_after(resp)
                wait = retry_after if retry_after is not None else min(5.0, 0.5 * (2 ** (attempt - 1)))
                last_error = APIError(f"GET {path} returned HTTP {resp.status_code}", resp.status_code)
                self.logger.warning(
                    "GET %s returned HTTP %d (attempt %d/%d); backing off %.2fs",
                    path,
                    resp.status_code,
                    attempt,
                    self.max_get_retries,
                    wait,
                )
                if attempt < self.max_get_retries:
                    self._sleep(wait)
                continue

            if resp.status_code >= 400:
                raise APIError(
                    f"GET {path} failed with HTTP {resp.status_code}: {resp.text[:300]}",
                    status_code=resp.status_code,
                )

            if not resp.text or not resp.text.strip():
                return {}
            try:
                return resp.json()
            except ValueError as exc:
                raise APIError(f"GET {path} returned invalid JSON: {exc}", status_code=resp.status_code) from exc

        raise APIError(f"GET {path} failed after {self.max_get_retries} attempts: {last_error}")

    def post(self, path: str, payload: dict[str, Any]) -> PostResult:
        """Send a single POST request without automatic retries.

        Classifies timeouts, connection failures, 409 conflicts, 5xx responses,
        and invalid JSON responses as AMBIGUOUS so callers reconcile state
        instead of blindly duplicating a side-effecting request.
        """
        url = self._url(path)
        self.rate_limiter.acquire()
        try:
            resp = self.session.post(url, headers=self._headers(), json=payload, timeout=self.timeout)
        except (requests.Timeout, requests.ConnectionError, requests.RequestException) as exc:
            return PostResult(
                outcome=PostOutcome.AMBIGUOUS,
                error=f"{type(exc).__name__}: {exc}",
            )

        status = resp.status_code
        if 200 <= status < 300:
            if not resp.text or not resp.text.strip():
                return PostResult(outcome=PostOutcome.SUCCEEDED, status_code=status, data={})
            try:
                return PostResult(outcome=PostOutcome.SUCCEEDED, status_code=status, data=resp.json())
            except ValueError as exc:
                return PostResult(
                    outcome=PostOutcome.AMBIGUOUS,
                    status_code=status,
                    error=f"Invalid JSON on HTTP {status}: {exc}",
                )

        if status == 429:
            return PostResult(
                outcome=PostOutcome.FAILED_DEFINITIVE,
                status_code=status,
                error="Rate limited (HTTP 429)",
                retry_after=self._parse_retry_after(resp) or 2.0,
            )

        if status == 409 or status >= 500:
            return PostResult(
                outcome=PostOutcome.AMBIGUOUS,
                status_code=status,
                error=f"HTTP {status}: {resp.text[:250]}",
            )

        return PostResult(
            outcome=PostOutcome.FAILED_DEFINITIVE,
            status_code=status,
            error=f"HTTP {status}: {resp.text[:250]}",
        )

    def fetch_status(self) -> dict[str, Any]:
        data = self.get(self.routes.status)
        return data if isinstance(data, dict) else {"raw": data}

    def fetch_rooms(self) -> Any:
        return self.get(self.routes.rooms)

    def fetch_bookings(self) -> Any:
        return self.get(self.routes.bookings)

    def fetch_events_paginated(self, after: Optional[str] = None, max_pages: int = 25) -> tuple[list[dict[str, Any]], Optional[str]]:
        """Follow event cursor / pagination safely until exhausted."""
        all_events: list[dict[str, Any]] = []
        cursor = after
        page: Optional[int] = None
        seen_cursors: set[str] = set()
        if cursor is not None:
            seen_cursors.add(f"c:{cursor}")

        for _ in range(max_pages):
            params: dict[str, Any] = {}
            if cursor is not None:
                params["after"] = cursor
            if page is not None:
                params["page"] = page

            payload = self.get(self.routes.events, params=params or None)
            if isinstance(payload, list):
                batch = [item for item in payload if isinstance(item, dict)]
                all_events.extend(batch)
                if batch:
                    last_cursor = _extract_event_cursor(batch[-1])
                    if last_cursor is not None and f"c:{last_cursor}" not in seen_cursors:
                        cursor = last_cursor
                break

            if not isinstance(payload, dict):
                break

            raw_items = payload.get("events") or payload.get("items") or payload.get("data") or []
            batch = [item for item in raw_items if isinstance(item, dict)]
            all_events.extend(batch)

            next_cursor = (
                payload.get("next_cursor")
                or payload.get("nextCursor")
                or payload.get("cursor")
                or payload.get("last_cursor")
            )
            has_more = bool(payload.get("has_more") or payload.get("hasMore"))

            if next_cursor is not None:
                next_cursor_str = str(next_cursor)
                if next_cursor_str != cursor and f"c:{next_cursor_str}" not in seen_cursors:
                    cursor = next_cursor_str
                    seen_cursors.add(f"c:{cursor}")
                    if has_more or batch:
                        # Continue if API indicates more pages OR if there is a new cursor
                        if has_more:
                            continue
                        # If has_more is explicitly present and False, stop.
                        if "has_more" in payload or "hasMore" in payload:
                            break
                        continue
            elif batch:
                derived = _extract_event_cursor(batch[-1])
                if derived is not None and derived != cursor and f"c:{derived}" not in seen_cursors:
                    cursor = derived
                    seen_cursors.add(f"c:{cursor}")
                    if has_more:
                        continue

            # Optional page-number pagination fallback
            next_page = payload.get("next_page")
            total_pages = payload.get("total_pages")
            current_page = payload.get("page")
            if next_page is not None and f"p:{next_page}" not in seen_cursors:
                page = int(next_page)
                seen_cursors.add(f"p:{page}")
                continue
            if current_page is not None and total_pages is not None and int(current_page) < int(total_pages):
                page = int(current_page) + 1
                if f"p:{page}" not in seen_cursors:
                    seen_cursors.add(f"p:{page}")
                    continue

            if not has_more:
                break
            # Guard against infinite loops if has_more=True without advancing cursor/page
            break

        return all_events, cursor

    def assign_room(self, booking_id: str, room_id: str) -> PostResult:
        path = self.routes.assign_room.format(booking_id=booking_id)
        return self.post(path, {"booking_id": booking_id, "room_id": room_id})

    def schedule_cleaning(self, room_id: str, reason: str = "checkout") -> PostResult:
        path = self.routes.clean_room.format(room_id=room_id)
        return self.post(path, {"room_id": room_id, "reason": reason})

    def dispatch_repair(self, room_id: str, issue_id: str, description: str = "") -> PostResult:
        payload: dict[str, Any] = {"room_id": room_id, "issue_id": issue_id}
        if description:
            payload["description"] = description
        return self.post(self.routes.dispatch_repair, payload)

    def reply_message(self, message_id: str, body: str, topics: list[str], escalate: bool) -> PostResult:
        path = self.routes.reply_message.format(message_id=message_id)
        return self.post(path, {"body": body, "topics": topics, "escalate": escalate})


def _extract_event_cursor(event: dict[str, Any]) -> Optional[str]:
    for key in ("cursor", "seq", "sequence", "event_id", "id"):
        val = event.get(key)
        if val is not None and str(val) != "":
            return str(val)
    return None


# ---------------------------------------------------------------------------
# Domain Models
# ---------------------------------------------------------------------------

def _normalize_size(value: Any) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip().lower()
    if text in ROOM_SIZE_RANK:
        return text
    if "family" in text or "suite" in text or "quad" in text or "triple" in text:
        return "family"
    if "double" in text or "queen" in text or "king" in text or "twin" in text:
        return "double"
    if "single" in text or "solo" in text:
        return "single"
    return None


def _size_for_party(party_size: Optional[int]) -> Optional[str]:
    if party_size is None:
        return None
    if party_size >= 3:
        return "family"
    if party_size == 2:
        return "double"
    if party_size == 1:
        return "single"
    return None


def _coerce_bool(value: Any) -> Optional[bool]:
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    text = str(value).strip().lower()
    if text in {"true", "1", "yes", "y"}:
        return True
    if text in {"false", "0", "no", "n"}:
        return False
    return None


def _coerce_int(value: Any) -> Optional[int]:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


@dataclass
class Room:
    room_id: str
    room_type: str = "single"
    floor: Optional[int] = None
    step_free: bool = False
    capacity: Optional[int] = None
    status: str = "vacant"  # vacant | occupied | out_of_service
    clean_status: str = "clean"  # clean | dirty | cleaning
    quiet: Optional[bool] = None
    out_of_service: bool = False
    occupied_by: Optional[str] = None
    dirty_since: Optional[datetime] = None
    checkout_time: Optional[datetime] = None
    attributes: dict[str, Any] = field(default_factory=dict)

    @property
    def is_step_free_floor_one(self) -> bool:
        return self.step_free and self.floor == 1

    @property
    def size_rank(self) -> int:
        return ROOM_SIZE_RANK.get(self.room_type, 1)


@dataclass
class Booking:
    booking_id: str
    guest_name: str = ""
    status: str = "confirmed"  # confirmed | arriving | checked_in | checked_out | cancelled
    room_type: str = "single"
    party_size: Optional[int] = None
    room_id: Optional[str] = None
    step_free: bool = False
    comments: str = ""
    arrival_time: Optional[datetime] = None
    checkout_time: Optional[datetime] = None
    checked_in_at: Optional[datetime] = None
    checked_out_at: Optional[datetime] = None
    cancelled: bool = False
    needs_room: bool = False
    last_event_seq: int = 0
    last_event_time: Optional[datetime] = None
    last_report_time: Optional[datetime] = None
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass
class RepairIssue:
    issue_id: str
    room_id: str
    description: str = ""
    reported_at: Optional[datetime] = None
    status: str = "open"  # open | dispatched | in_progress | completed
    urgent: bool = False
    blocks_room: bool = True
    completed_at: Optional[datetime] = None


@dataclass
class GuestMessage:
    message_id: str
    guest_name: str = ""
    booking_id: Optional[str] = None
    room_id: Optional[str] = None
    body: str = ""
    received_at: Optional[datetime] = None
    replied: bool = False
    replied_at: Optional[datetime] = None
    topics: list[str] = field(default_factory=list)
    escalate: bool = False


@dataclass
class Notice:
    notice_id: str
    title: str = ""
    body: str = ""
    severity: str = "info"
    deadline: Optional[datetime] = None
    received_at: Optional[datetime] = None
    acknowledged: bool = False
    action_executed: bool = False
    action_payload: Optional[dict[str, Any]] = None
    displayed: bool = False
    warned_deadline: bool = False


@dataclass
class ActiveJob:
    job_id: str
    room_id: str
    job_type: str  # cleaning | repair
    started_at: datetime
    expected_duration_min: float
    deadline: Optional[datetime] = None
    awaiting_completion_event: bool = False


@dataclass
class ActionRecord:
    key: str
    action_type: str  # assign_room | clean_room | dispatch_repair | reply_message | notice_action
    target: str
    payload: dict[str, Any]
    status: str  # pending | succeeded | failed_definitive | ambiguous
    attempts: int = 0
    last_hotel_time: Optional[str] = None
    last_error: str = ""
    status_code: Optional[int] = None
    created_at_wall: float = field(default_factory=time.time)
    not_before_wall: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ActionRecord":
        return cls(**{k: v for k, v in data.items() if k in {f.name for f in dataclasses.fields(cls)}})


@dataclass
class PendingApproval:
    approval_id: str
    action_key: str
    action_type: str
    description: str
    execute_fn: Callable[[], None]
    deadline: Optional[datetime] = None


# ---------------------------------------------------------------------------
# Action Ledger (Idempotency & Ambiguous POST Tracking)
# ---------------------------------------------------------------------------

class ActionLedger:
    """Tracks every POST attempt to prevent duplicate or blind retries."""

    def __init__(self) -> None:
        self.records: dict[str, ActionRecord] = {}

    def can_attempt(self, key: str, now_wall: Optional[float] = None) -> bool:
        rec = self.records.get(key)
        if rec is None:
            return True
        if rec.status in {"pending", "succeeded", "ambiguous"}:
            return False
        if rec.status == "failed_definitive":
            now = time.time() if now_wall is None else now_wall
            return now >= rec.not_before_wall
        return False

    def has_blocking_prefix(self, prefix: str) -> bool:
        return any(
            k.startswith(prefix) and rec.status in {"pending", "succeeded", "ambiguous"}
            for k, rec in self.records.items()
        )

    def has_active_or_ambiguous(self, action_type: str, target: str) -> bool:
        return any(
            rec.action_type == action_type
            and rec.target == target
            and rec.status in {"pending", "succeeded", "ambiguous"}
            for rec in self.records.values()
        )

    def mark_pending(
        self,
        key: str,
        action_type: str,
        target: str,
        payload: dict[str, Any],
        hotel_time: Optional[datetime],
    ) -> ActionRecord:
        existing = self.records.get(key)
        attempts = (existing.attempts + 1) if existing else 1
        rec = ActionRecord(
            key=key,
            action_type=action_type,
            target=target,
            payload=payload,
            status="pending",
            attempts=attempts,
            last_hotel_time=hotel_time.isoformat() if hotel_time else None,
        )
        self.records[key] = rec
        return rec

    def record_result(self, key: str, result: PostResult, now_wall: Optional[float] = None) -> ActionRecord:
        rec = self.records[key]
        rec.status_code = result.status_code
        rec.last_error = result.error
        if result.outcome == PostOutcome.SUCCEEDED:
            rec.status = "succeeded"
        elif result.outcome == PostOutcome.AMBIGUOUS:
            rec.status = "ambiguous"
        else:
            rec.status = "failed_definitive"
            now = time.time() if now_wall is None else now_wall
            wait = result.retry_after if result.retry_after is not None else 15.0
            rec.not_before_wall = now + wait
        return rec

    def resolve(self, key: str, status: str, reason: str = "") -> bool:
        if key not in self.records or status not in {"succeeded", "failed_definitive"}:
            return False
        rec = self.records[key]
        rec.status = status
        rec.last_error = reason or f"Manually resolved as {status}"
        if status == "failed_definitive":
            rec.not_before_wall = 0.0
        return True

    def ambiguous_records(self) -> list[ActionRecord]:
        return [r for r in self.records.values() if r.status == "ambiguous"]

    def to_dict(self) -> dict[str, Any]:
        return {k: v.to_dict() for k, v in self.records.items()}

    def load_dict(self, data: dict[str, Any]) -> None:
        self.records = {k: ActionRecord.from_dict(v) for k, v in data.items()}


# ---------------------------------------------------------------------------
# Authoritative Event-Driven State Store
# ---------------------------------------------------------------------------

class HotelState:
    """Maintains authoritative hotel state combining snapshots and events."""

    def __init__(self, logger: Optional[logging.Logger] = None) -> None:
        self.logger = logger or logging.getLogger("hotel_agent")
        self.hotel_time: Optional[datetime] = None
        self.day_id: Optional[str] = None
        self.day_status: str = "unknown"
        self.day_ended: bool = False
        self.event_cursor: Optional[str] = None
        self.seen_event_ids: set[str] = set()
        self.event_seq: int = 0

        self.rooms: dict[str, Room] = {}
        self.bookings: dict[str, Booking] = {}
        self.repairs: dict[str, RepairIssue] = {}
        self.messages: dict[str, GuestMessage] = {}
        self.notices: dict[str, Notice] = {}

        self.active_cleanings: dict[str, ActiveJob] = {}  # keyed by room_id
        self.active_repairs: dict[str, ActiveJob] = {}  # keyed by issue_id

    def apply_status(self, status_payload: dict[str, Any]) -> None:
        ht = parse_hotel_time(
            status_payload.get("hotel_time")
            or status_payload.get("current_time")
            or status_payload.get("time")
            or status_payload.get("clock"),
            anchor=self.hotel_time,
        )
        if ht is not None and (self.hotel_time is None or ht >= self.hotel_time):
            self.hotel_time = ht

        day_id = status_payload.get("day_id") or status_payload.get("session_id")
        if day_id is not None:
            self.day_id = str(day_id)

        raw_state = str(
            status_payload.get("status")
            or status_payload.get("state")
            or status_payload.get("day_status")
            or ""
        ).strip().lower()
        if raw_state:
            self.day_status = raw_state
            if raw_state in DAY_ENDED_STATUSES:
                self.day_ended = True

        if status_payload.get("day_ended") is True or status_payload.get("ended") is True or status_payload.get("finished") is True:
            self.day_ended = True
        if status_payload.get("is_running") is False and self.day_status in DAY_ENDED_STATUSES:
            self.day_ended = True

        # Optional embedded notices/messages/repairs if status includes them
        for item in _extract_list(status_payload, "notices"):
            self._upsert_notice(item, event_time=self.hotel_time)

    def apply_rooms_snapshot(self, payload: Any) -> None:
        rooms_list = _extract_list(payload, "rooms")
        for item in rooms_list:
            rid = str(item.get("room_id") or item.get("id") or item.get("number") or "").strip()
            if not rid:
                continue
            existing = self.rooms.get(rid)
            room_type = _normalize_size(item.get("type") or item.get("room_type") or item.get("size")) or (
                existing.room_type if existing else "single"
            )
            floor = _coerce_int(item.get("floor"))
            if floor is None and existing is not None:
                floor = existing.floor
            step_free_val = _coerce_bool(item.get("step_free"))
            if step_free_val is None:
                step_free_val = _coerce_bool(item.get("accessible"))
            if step_free_val is None:
                step_free_val = existing.step_free if existing else False
            if floor is not None and floor != 1 and item.get("step_free") is None:
                step_free_val = False

            capacity = _coerce_int(item.get("capacity") or item.get("max_guests"))
            if capacity is None and existing is not None:
                capacity = existing.capacity

            raw_status = str(item.get("status") or item.get("occupancy") or "").strip().lower()
            raw_clean = str(item.get("clean_status") or item.get("cleaning_status") or item.get("housekeeping") or "").strip().lower()
            is_dirty_flag = _coerce_bool(item.get("dirty"))
            is_clean_flag = _coerce_bool(item.get("clean"))
            is_occupied_flag = _coerce_bool(item.get("occupied"))
            is_oos_flag = _coerce_bool(item.get("out_of_service")) or _coerce_bool(item.get("maintenance"))

            status = existing.status if existing else "vacant"
            clean_status = existing.clean_status if existing else "clean"
            out_of_service = bool(is_oos_flag) if is_oos_flag is not None else (existing.out_of_service if existing else False)

            if raw_status in OCCUPIED_ROOM_STATUSES or is_occupied_flag is True:
                status = "occupied"
            elif raw_status in OUT_OF_SERVICE_STATUSES:
                status = "out_of_service"
                out_of_service = True
            elif raw_status in DIRTY_ROOM_STATUSES:
                status = "vacant"
                clean_status = "dirty"
            elif raw_status in CLEANING_ROOM_STATUSES:
                status = "vacant"
                clean_status = "cleaning"
            elif raw_status in {"vacant", "free", "available", "empty", "ready", "clean"}:
                status = "vacant"
                if raw_status == "clean" or raw_status == "ready":
                    clean_status = "clean"
            elif is_occupied_flag is False:
                status = "vacant"

            if raw_clean in DIRTY_ROOM_STATUSES or is_dirty_flag is True:
                clean_status = "dirty"
            elif raw_clean in CLEANING_ROOM_STATUSES:
                clean_status = "cleaning"
            elif raw_clean in {"clean", "ready", "cleaned"} or is_clean_flag is True:
                clean_status = "clean"

            occupied_by = item.get("booking_id") or item.get("guest_booking_id") or (
                existing.occupied_by if existing and status == "occupied" else None
            )
            quiet = _coerce_bool(item.get("quiet"))
            if quiet is None and existing is not None:
                quiet = existing.quiet
            # Check tags/features list for quiet / step_free
            features = item.get("features") or item.get("tags") or []
            if isinstance(features, list):
                lower_feats = {str(f).lower() for f in features}
                if "quiet" in lower_feats:
                    quiet = True
                if "step_free" in lower_feats or "step-free" in lower_feats:
                    step_free_val = True

            dirty_since = existing.dirty_since if existing else None
            checkout_time = parse_hotel_time(item.get("checkout_time") or item.get("last_checkout"), anchor=self.hotel_time)
            if checkout_time is None and existing is not None:
                checkout_time = existing.checkout_time
            if clean_status == "dirty" and dirty_since is None:
                dirty_since = checkout_time or self.hotel_time
            if clean_status == "clean":
                dirty_since = None

            # Preserve event-driven occupied/dirty state if we already saw a newer checkout/arrival
            self.rooms[rid] = Room(
                room_id=rid,
                room_type=room_type,
                floor=floor,
                step_free=bool(step_free_val),
                capacity=capacity,
                status=status,
                clean_status=clean_status,
                quiet=quiet,
                out_of_service=out_of_service,
                occupied_by=str(occupied_by) if occupied_by else None,
                dirty_since=dirty_since,
                checkout_time=checkout_time,
                attributes=item,
            )

            # Reconcile cleaning job if room snapshot confirms clean
            if clean_status == "clean" and rid in self.active_cleanings:
                self.active_cleanings.pop(rid, None)

    def apply_bookings_report(self, payload: Any) -> None:
        """Apply hourly /bookings report without overwriting newer event-driven state."""
        report_time: Optional[datetime] = None
        if isinstance(payload, dict):
            report_time = parse_hotel_time(
                payload.get("generated_at") or payload.get("updated_at") or payload.get("as_of"),
                anchor=self.hotel_time,
            )
        bookings_list = _extract_list(payload, "bookings")

        for item in bookings_list:
            bid = str(item.get("booking_id") or item.get("id") or "").strip()
            if not bid:
                continue
            item_updated = parse_hotel_time(item.get("updated_at") or item.get("modified_at"), anchor=self.hotel_time) or report_time
            existing = self.bookings.get(bid)
            if existing is not None and existing.last_event_seq > 0:
                # Stale report guard: never regress or overwrite event-updated booking!
                is_strictly_newer = (
                    item_updated is not None
                    and existing.last_event_time is not None
                    and item_updated > existing.last_event_time
                )
                if not is_strictly_newer:
                    if not existing.guest_name and item.get("guest_name"):
                        existing.guest_name = str(item["guest_name"])
                    if not existing.comments and (item.get("comments") or item.get("notes")):
                        existing.comments = str(item.get("comments") or item.get("notes"))
                    if existing.party_size is None:
                        existing.party_size = _coerce_int(item.get("guests") or item.get("party_size"))
                    existing.last_report_time = report_time
                    continue
                # Even if report has a newer timestamp, never resurrect cancelled/checked-out bookings.
                incoming_status = _normalize_booking_status(item)
                if existing.cancelled or existing.status in CHECKED_OUT_BOOKING_STATUSES:
                    if incoming_status not in CHECKED_OUT_BOOKING_STATUSES | CANCELLED_BOOKING_STATUSES:
                        continue

            booking = self._parse_booking_dict(item, existing=existing, report_time=report_time)
            self.bookings[bid] = booking

    def apply_event(self, event: dict[str, Any]) -> bool:
        """Apply a single event immediately. Returns False if event was a duplicate."""
        eid = _extract_event_cursor(event)
        if eid is not None:
            if eid in self.seen_event_ids:
                return False
            self.seen_event_ids.add(eid)

        self.event_seq += 1
        event_time = parse_hotel_time(
            event.get("hotel_time") or event.get("timestamp") or event.get("time") or event.get("created_at"),
            anchor=self.hotel_time,
        )
        if event_time is not None and (self.hotel_time is None or event_time >= self.hotel_time):
            self.hotel_time = event_time

        etype = str(event.get("type") or event.get("event_type") or event.get("kind") or "").strip().lower()
        data = event.get("data") if isinstance(event.get("data"), dict) else {}
        merged = {**data, **{k: v for k, v in event.items() if k != "data"}}

        if etype in {"day_end", "day_ended", "end_of_day", "simulation_ended", "shift_ended"}:
            self.day_ended = True
            self.day_status = "ended"
            return True

        # Booking lifecycle events
        if etype in {
            "booking_created",
            "new_booking",
            "booking_updated",
            "booking_changed",
            "booking_modified",
            "booking_amended",
            "booking_cancelled",
            "booking_canceled",
            "cancellation",
            "guest_arrived",
            "arrival",
            "checkin",
            "check_in",
            "checked_in",
            "room_assigned",
            "booking_assigned",
            "guest_checkout",
            "guest_checked_out",
            "checkout",
            "check_out",
            "checked_out",
            "no_show",
        }:
            self._apply_booking_event(etype, merged, event_time)
            return True

        # Room / cleaning events
        if etype in {
            "room_dirty",
            "room_marked_dirty",
            "cleaning_started",
            "room_cleaning_started",
            "cleaning_completed",
            "cleaning_done",
            "room_cleaned",
            "room_clean",
            "room_out_of_service",
            "room_status_changed",
        }:
            self._apply_room_event(etype, merged, event_time)
            return True

        # Repair / maintenance events
        if etype in {
            "repair_needed",
            "repair_reported",
            "maintenance_reported",
            "maintenance_needed",
            "issue_reported",
            "repair_started",
            "repair_dispatched",
            "repair_completed",
            "repair_done",
            "repair_resolved",
            "maintenance_completed",
        }:
            self._apply_repair_event(etype, merged, event_time)
            return True

        # Guest message events
        if etype in {"message", "guest_message", "message_received", "new_message", "message_replied"}:
            self._apply_message_event(etype, merged, event_time)
            return True

        # Notice events
        if etype in {"notice", "new_notice", "notice_posted", "alert", "announcement"}:
            self._upsert_notice(merged, event_time)
            return True

        # Generic fallback: detect booking/message/repair/notice payloads by shape
        if "message_id" in merged and ("body" in merged or "text" in merged or "content" in merged):
            self._apply_message_event("guest_message", merged, event_time)
            return True
        if "notice_id" in merged:
            self._upsert_notice(merged, event_time)
            return True
        if "issue_id" in merged or "repair_id" in merged:
            self._apply_repair_event("repair_reported", merged, event_time)
            return True

        self.logger.debug("Unhandled event type=%r id=%r", etype, eid)
        return True

    def _parse_booking_dict(
        self,
        item: dict[str, Any],
        existing: Optional[Booking] = None,
        report_time: Optional[datetime] = None,
        event_time: Optional[datetime] = None,
    ) -> Booking:
        bid = str(item.get("booking_id") or item.get("id") or (existing.booking_id if existing else "")).strip()
        guest_name = str(item.get("guest_name") or item.get("guest") or (existing.guest_name if existing else ""))
        party_size = _coerce_int(item.get("guests") or item.get("party_size") or item.get("num_guests"))
        if party_size is None and existing is not None:
            party_size = existing.party_size

        raw_type = item.get("room_type") or item.get("type") or item.get("size")
        room_type = _normalize_size(raw_type) or (existing.room_type if existing else None) or _size_for_party(party_size) or "single"

        room_id_val = item.get("room_id") if "room_id" in item else item.get("assigned_room")
        if room_id_val is not None:
            room_id = str(room_id_val).strip() or None
        else:
            room_id = existing.room_id if existing else None

        step_free_val = _coerce_bool(item.get("step_free"))
        if step_free_val is None:
            step_free_val = _coerce_bool(item.get("accessible"))
        if step_free_val is None:
            step_free_val = existing.step_free if existing else False

        comments = item.get("comments")
        if comments is None:
            comments = item.get("notes")
        if comments is None:
            comments = item.get("special_requests")
        comments_str = str(comments) if comments is not None else (existing.comments if existing else "")

        status = _normalize_booking_status(item) or (existing.status if existing else "confirmed")
        cancelled = status in CANCELLED_BOOKING_STATUSES or bool(_coerce_bool(item.get("cancelled")))
        if cancelled:
            status = "cancelled"

        arrival_time = parse_hotel_time(item.get("arrival_time") or item.get("check_in_time") or item.get("eta"), anchor=self.hotel_time)
        if arrival_time is None and existing is not None:
            arrival_time = existing.arrival_time
        checkout_time = parse_hotel_time(item.get("checkout_time") or item.get("check_out_time"), anchor=self.hotel_time)
        if checkout_time is None and existing is not None:
            checkout_time = existing.checkout_time
        checked_in_at = parse_hotel_time(item.get("checked_in_at"), anchor=self.hotel_time) or (existing.checked_in_at if existing else None)
        checked_out_at = parse_hotel_time(item.get("checked_out_at"), anchor=self.hotel_time) or (existing.checked_out_at if existing else None)

        needs_room = bool(
            not cancelled
            and status not in CHECKED_OUT_BOOKING_STATUSES
            and not room_id
            and (status in ARRIVING_BOOKING_STATUSES or status == "checked_in" or bool(_coerce_bool(item.get("arrived"))))
        )

        return Booking(
            booking_id=bid,
            guest_name=guest_name,
            status=status,
            room_type=room_type,
            party_size=party_size,
            room_id=room_id,
            step_free=bool(step_free_val),
            comments=comments_str,
            arrival_time=arrival_time,
            checkout_time=checkout_time,
            checked_in_at=checked_in_at,
            checked_out_at=checked_out_at,
            cancelled=cancelled,
            needs_room=needs_room,
            last_event_seq=existing.last_event_seq if existing else 0,
            last_event_time=event_time or (existing.last_event_time if existing else None),
            last_report_time=report_time if report_time is not None else (existing.last_report_time if existing else None),
            raw=item,
        )

    def _apply_booking_event(self, etype: str, data: dict[str, Any], event_time: Optional[datetime]) -> None:
        nested = data.get("booking") if isinstance(data.get("booking"), dict) else {}
        payload = {**nested, **data}
        bid = str(payload.get("booking_id") or payload.get("id") or "").strip()
        if not bid:
            return

        existing = self.bookings.get(bid)
        old_room_id = existing.room_id if existing else None
        booking = self._parse_booking_dict(payload, existing=existing, event_time=event_time)
        booking.last_event_seq = self.event_seq
        if event_time is not None:
            booking.last_event_time = event_time

        if etype in {"booking_cancelled", "booking_canceled", "cancellation", "no_show"}:
            booking.cancelled = True
            booking.status = "cancelled"
            booking.needs_room = False
            # Free room if guest had not actually checked in and room was only reserved
            if old_room_id and old_room_id in self.rooms:
                rm = self.rooms[old_room_id]
                if rm.occupied_by == bid and existing and existing.status not in CHECKED_IN_BOOKING_STATUSES:
                    rm.occupied_by = None
                    if rm.status == "occupied":
                        rm.status = "vacant"
            booking.room_id = None

        elif etype in {"guest_arrived", "arrival"}:
            if not booking.cancelled and booking.status not in CHECKED_OUT_BOOKING_STATUSES:
                booking.status = "arriving"
                booking.arrival_time = event_time or booking.arrival_time or self.hotel_time
                booking.needs_room = booking.room_id is None

        elif etype in {"checkin", "check_in", "checked_in"}:
            if not booking.cancelled:
                booking.status = "checked_in"
                booking.checked_in_at = event_time or self.hotel_time
                booking.needs_room = booking.room_id is None
                if booking.room_id and booking.room_id in self.rooms:
                    rm = self.rooms[booking.room_id]
                    rm.status = "occupied"
                    rm.occupied_by = bid

        elif etype in {"room_assigned", "booking_assigned"}:
            if booking.room_id:
                booking.needs_room = False
                if booking.room_id in self.rooms:
                    rm = self.rooms[booking.room_id]
                    rm.occupied_by = bid
                    if booking.status in CHECKED_IN_BOOKING_STATUSES:
                        rm.status = "occupied"

        elif etype in {"guest_checkout", "guest_checked_out", "checkout", "check_out", "checked_out"}:
            booking.status = "checked_out"
            booking.needs_room = False
            checkout_ts = event_time or self.hotel_time
            booking.checked_out_at = checkout_ts
            target_room_id = booking.room_id or old_room_id
            if target_room_id and target_room_id in self.rooms:
                rm = self.rooms[target_room_id]
                rm.status = "vacant"
                rm.clean_status = "dirty"
                rm.occupied_by = None
                rm.checkout_time = checkout_ts
                rm.dirty_since = checkout_ts
                self.active_cleanings.pop(target_room_id, None)
            elif target_room_id:
                # Create stub room so we don't lose the dirty checkout event
                self.rooms[target_room_id] = Room(
                    room_id=target_room_id,
                    status="vacant",
                    clean_status="dirty",
                    checkout_time=checkout_ts,
                    dirty_since=checkout_ts,
                )

        elif etype in {"booking_created", "new_booking"}:
            booking.needs_room = bool(
                not booking.cancelled
                and booking.room_id is None
                and booking.status in (ARRIVING_BOOKING_STATUSES | CHECKED_IN_BOOKING_STATUSES)
            )
            if booking.room_id and booking.room_id in self.rooms and booking.status in CHECKED_IN_BOOKING_STATUSES:
                self.rooms[booking.room_id].status = "occupied"
                self.rooms[booking.room_id].occupied_by = bid

        elif etype in {"booking_updated", "booking_changed", "booking_modified", "booking_amended"}:
            if not booking.cancelled and booking.status not in CHECKED_OUT_BOOKING_STATUSES:
                booking.needs_room = bool(
                    booking.room_id is None
                    and booking.status in (ARRIVING_BOOKING_STATUSES | CHECKED_IN_BOOKING_STATUSES)
                )

        self.bookings[bid] = booking

    def _apply_room_event(self, etype: str, data: dict[str, Any], event_time: Optional[datetime]) -> None:
        rid = str(data.get("room_id") or data.get("room") or "").strip()
        if not rid:
            return
        rm = self.rooms.get(rid) or Room(room_id=rid)
        if etype in {"room_dirty", "room_marked_dirty"}:
            rm.clean_status = "dirty"
            rm.dirty_since = event_time or rm.dirty_since or self.hotel_time
        elif etype in {"cleaning_started", "room_cleaning_started"}:
            rm.clean_status = "cleaning"
            if rid not in self.active_cleanings:
                started = event_time or self.hotel_time or datetime(2026, 1, 1, tzinfo=timezone.utc)
                self.active_cleanings[rid] = ActiveJob(
                    job_id=f"clean:{rid}",
                    room_id=rid,
                    job_type="cleaning",
                    started_at=started,
                    expected_duration_min=CLEANING_DURATION_MIN,
                    deadline=add_hotel_minutes(rm.checkout_time or rm.dirty_since, CLEANING_DEADLINE_MIN),
                )
        elif etype in {"cleaning_completed", "cleaning_done", "room_cleaned", "room_clean"}:
            rm.clean_status = "clean"
            rm.dirty_since = None
            self.active_cleanings.pop(rid, None)
        elif etype == "room_out_of_service":
            rm.out_of_service = True
            rm.status = "out_of_service"
        elif etype == "room_status_changed":
            raw_status = str(data.get("status") or "").strip().lower()
            raw_clean = str(data.get("clean_status") or "").strip().lower()
            if raw_status in OCCUPIED_ROOM_STATUSES:
                rm.status = "occupied"
            elif raw_status in OUT_OF_SERVICE_STATUSES:
                rm.out_of_service = True
                rm.status = "out_of_service"
            elif raw_status in {"vacant", "free", "available"}:
                rm.status = "vacant"
                rm.out_of_service = False
            if raw_clean in DIRTY_ROOM_STATUSES:
                rm.clean_status = "dirty"
                rm.dirty_since = event_time or rm.dirty_since or self.hotel_time
            elif raw_clean in {"clean", "ready"}:
                rm.clean_status = "clean"
                rm.dirty_since = None
                self.active_cleanings.pop(rid, None)
        self.rooms[rid] = rm

    def _apply_repair_event(self, etype: str, data: dict[str, Any], event_time: Optional[datetime]) -> None:
        issue_id = str(data.get("issue_id") or data.get("repair_id") or data.get("ticket_id") or data.get("id") or "").strip()
        rid = str(data.get("room_id") or data.get("room") or "").strip()
        if not issue_id:
            if rid:
                issue_id = f"repair-{rid}-{self.event_seq}"
            else:
                return

        existing = self.repairs.get(issue_id)
        if not rid and existing is not None:
            rid = existing.room_id
        desc = str(data.get("description") or data.get("issue") or data.get("summary") or (existing.description if existing else ""))
        urgent = bool(_coerce_bool(data.get("urgent")) or _coerce_bool(data.get("safety")) or (existing.urgent if existing else False))
        if _has_safety_risk(desc):
            urgent = True

        blocks_room = _coerce_bool(data.get("blocks_room"))
        if blocks_room is None:
            blocks_room = existing.blocks_room if existing else True

        reported_at = parse_hotel_time(data.get("reported_at"), anchor=self.hotel_time) or (
            existing.reported_at if existing else event_time or self.hotel_time
        )
        raw_status = str(data.get("status") or "").strip().lower()

        if etype in {"repair_completed", "repair_done", "repair_resolved", "maintenance_completed"} or raw_status in RESOLVED_REPAIR_STATUSES:
            issue = existing or RepairIssue(issue_id=issue_id, room_id=rid, description=desc, reported_at=reported_at, urgent=urgent, blocks_room=blocks_room)
            issue.status = "completed"
            issue.completed_at = event_time or self.hotel_time
            self.repairs[issue_id] = issue
            self.active_repairs.pop(issue_id, None)
            # Clear out_of_service if no other unresolved blocking repair remains for the room
            if rid and rid in self.rooms and not self.room_has_open_blocking_repair(rid):
                rm = self.rooms[rid]
                if rm.out_of_service:
                    rm.out_of_service = False
                    if rm.status == "out_of_service":
                        rm.status = "vacant"
            return

        if etype in {"repair_started", "repair_dispatched"} or raw_status in ACTIVE_REPAIR_STATUSES:
            issue = existing or RepairIssue(issue_id=issue_id, room_id=rid, description=desc, reported_at=reported_at, urgent=urgent, blocks_room=blocks_room)
            issue.status = "in_progress"
            self.repairs[issue_id] = issue
            if issue_id not in self.active_repairs:
                started = event_time or self.hotel_time or datetime(2026, 1, 1, tzinfo=timezone.utc)
                self.active_repairs[issue_id] = ActiveJob(
                    job_id=issue_id,
                    room_id=rid,
                    job_type="repair",
                    started_at=started,
                    expected_duration_min=REPAIR_DURATION_MIN,
                    deadline=add_hotel_minutes(issue.reported_at, REPAIR_DEADLINE_MIN),
                    awaiting_completion_event=True,
                )
            return

        # New or updated repair issue
        status = existing.status if existing else "open"
        issue = RepairIssue(
            issue_id=issue_id,
            room_id=rid,
            description=desc,
            reported_at=reported_at,
            status=status,
            urgent=urgent,
            blocks_room=blocks_room,
        )
        self.repairs[issue_id] = issue

    def _apply_message_event(self, etype: str, data: dict[str, Any], event_time: Optional[datetime]) -> None:
        mid = str(data.get("message_id") or data.get("id") or "").strip()
        if not mid:
            return
        existing = self.messages.get(mid)
        if etype == "message_replied" or _coerce_bool(data.get("replied")) is True:
            if existing is not None:
                existing.replied = True
                existing.replied_at = event_time or self.hotel_time
            else:
                self.messages[mid] = GuestMessage(
                    message_id=mid,
                    body=str(data.get("body") or data.get("text") or ""),
                    received_at=event_time or self.hotel_time,
                    replied=True,
                    replied_at=event_time or self.hotel_time,
                )
            return

        body = str(data.get("body") or data.get("text") or data.get("content") or data.get("message") or (existing.body if existing else ""))
        guest_name = str(data.get("guest_name") or data.get("from") or (existing.guest_name if existing else ""))
        booking_id = data.get("booking_id") or (existing.booking_id if existing else None)
        room_id = data.get("room_id") or (existing.room_id if existing else None)
        received_at = parse_hotel_time(data.get("received_at"), anchor=self.hotel_time) or (
            existing.received_at if existing else event_time or self.hotel_time
        )
        self.messages[mid] = GuestMessage(
            message_id=mid,
            guest_name=guest_name,
            booking_id=str(booking_id) if booking_id else None,
            room_id=str(room_id) if room_id else None,
            body=body,
            received_at=received_at,
            replied=existing.replied if existing else False,
            replied_at=existing.replied_at if existing else None,
            topics=existing.topics if existing else [],
            escalate=existing.escalate if existing else False,
        )

    def _upsert_notice(self, data: dict[str, Any], event_time: Optional[datetime]) -> None:
        nid = str(data.get("notice_id") or data.get("id") or f"notice-{self.event_seq}").strip()
        existing = self.notices.get(nid)
        deadline = parse_hotel_time(
            data.get("deadline") or data.get("due_at") or data.get("expires_at"),
            anchor=self.hotel_time,
        ) or (existing.deadline if existing else None)
        action_payload = data.get("action") if isinstance(data.get("action"), dict) else (existing.action_payload if existing else None)
        self.notices[nid] = Notice(
            notice_id=nid,
            title=str(data.get("title") or data.get("subject") or (existing.title if existing else "Notice")),
            body=str(data.get("body") or data.get("message") or data.get("text") or (existing.body if existing else "")),
            severity=str(data.get("severity") or data.get("priority") or (existing.severity if existing else "info")).lower(),
            deadline=deadline,
            received_at=(existing.received_at if existing else event_time or self.hotel_time),
            acknowledged=existing.acknowledged if existing else False,
            action_executed=existing.action_executed if existing else False,
            action_payload=action_payload,
            displayed=existing.displayed if existing else False,
            warned_deadline=existing.warned_deadline if existing else False,
        )

    def is_room_occupied(self, room_id: str) -> bool:
        rm = self.rooms.get(room_id)
        if rm is not None and rm.status in OCCUPIED_ROOM_STATUSES:
            return True
        for b in self.bookings.values():
            if not b.cancelled and b.status in CHECKED_IN_BOOKING_STATUSES and b.room_id == room_id:
                return True
        return False

    def is_room_reserved(self, room_id: str, ignore_booking_id: Optional[str] = None) -> bool:
        for b in self.bookings.values():
            if b.booking_id == ignore_booking_id:
                continue
            if b.cancelled or b.status in CHECKED_OUT_BOOKING_STATUSES:
                continue
            if b.room_id == room_id:
                return True
        return False

    def room_has_open_blocking_repair(self, room_id: str) -> bool:
        return any(
            rep.room_id == room_id and rep.status != "completed" and rep.blocks_room
            for rep in self.repairs.values()
        )

    def room_has_open_any_repair(self, room_id: str) -> bool:
        return any(rep.room_id == room_id and rep.status != "completed" for rep in self.repairs.values())

    def reconcile_jobs(self) -> None:
        """Advance/reconcile elapsed cleaning slots using hotel_time."""
        if self.hotel_time is None:
            return
        # Release cleaning slots after 30 hotel minutes (room only becomes clean when confirmed by event/snapshot).
        finished_cleanings = [
            rid
            for rid, job in self.active_cleanings.items()
            if (hotel_minutes_between(job.started_at, self.hotel_time) or 0.0) >= job.expected_duration_min
        ]
        for rid in finished_cleanings:
            job = self.active_cleanings.pop(rid)
            self.logger.info(
                "Cleaning slot freed for room %s after %.0f hotel min (awaiting clean confirmation).",
                rid,
                hotel_minutes_between(job.started_at, self.hotel_time) or 0.0,
            )

        # Warn if a repair job stays active beyond expected duration without a completion event.
        for issue_id, job in self.active_repairs.items():
            elapsed = hotel_minutes_between(job.started_at, self.hotel_time) or 0.0
            if elapsed >= job.expected_duration_min + 15.0:
                self.logger.warning(
                    "Repair %s (room %s) still awaiting completion event after %.0f hotel min.",
                    issue_id,
                    job.room_id,
                    elapsed,
                )


def _extract_list(payload: Any, key: str) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        items = payload.get(key) or payload.get("items") or payload.get("data") or []
        if isinstance(items, list):
            return [item for item in items if isinstance(item, dict)]
    return []


def _normalize_booking_status(item: dict[str, Any]) -> str:
    raw = str(item.get("status") or item.get("state") or "").strip().lower()
    if raw in CANCELLED_BOOKING_STATUSES:
        return "cancelled"
    if raw in CHECKED_OUT_BOOKING_STATUSES:
        return "checked_out"
    if raw in CHECKED_IN_BOOKING_STATUSES:
        return "checked_in"
    if raw in ARRIVING_BOOKING_STATUSES:
        return "arriving"
    return raw or "confirmed"


# ---------------------------------------------------------------------------
# Room Requirements & Optimal Assignment
# ---------------------------------------------------------------------------

@dataclass
class BookingRequirements:
    min_size: str
    step_free_required: bool = False
    prefer_step_free: bool = False
    required_floor: Optional[int] = None
    prefer_quiet: bool = False


_NEGATED_STEP_FREE_RE = re.compile(
    r"\b(?:no need for|don'?t need|do not need|not requiring|no longer need|without)\s+"
    r"(?:a\s+|an\s+)?(?:step[- ]?free|ground[- ]?floor|floor\s*1|first[- ]?floor|accessible)\b",
    re.IGNORECASE,
)
_STEP_FREE_REQUIREMENT_RE = re.compile(
    r"\b(?:step[- ]?free|wheelchair|mobility|accessible|no stairs|cannot do stairs|can'?t do stairs|"
    r"unable to use stairs|avoid stairs|ground[- ]?floor|floor\s*1|first[- ]?floor|walker|crutches)\b",
    re.IGNORECASE,
)
_PREFER_RE = re.compile(r"\b(?:prefer|ideally|if possible|would like|nice to have)\b", re.IGNORECASE)
_QUIET_RE = re.compile(r"\b(?:quiet|away from (?:street|noise|lift|elevator)|silent|peaceful)\b", re.IGNORECASE)
_FLOOR_REQ_RE = re.compile(r"\bfloor\s*(\d+)\b", re.IGNORECASE)


def parse_booking_requirements(booking: Booking) -> BookingRequirements:
    min_rank = ROOM_SIZE_RANK.get(_normalize_size(booking.room_type) or "single", 1)
    party_size_type = _size_for_party(booking.party_size)
    if party_size_type:
        min_rank = max(min_rank, ROOM_SIZE_RANK[party_size_type])

    comments = booking.comments or ""
    low = comments.lower()

    # Check explicit room size requests in comments
    if re.search(r"\b(?:family room|family size|need(?:s)?\s+(?:a\s+)?family|cot|crib|extra bed|kids?|children)\b", low):
        min_rank = max(min_rank, ROOM_SIZE_RANK["family"])
    elif re.search(r"\b(?:double room|need(?:s)?\s+(?:a\s+)?double|upgrade to double|two beds|twin beds|queen|king)\b", low):
        min_rank = max(min_rank, ROOM_SIZE_RANK["double"])

    # Step-free detection (respect explicit negation and distinguish prefer vs require)
    step_free_required = bool(booking.step_free)
    prefer_step_free = False
    cleaned_for_step_free = _NEGATED_STEP_FREE_RE.sub("", comments)
    if not step_free_required and _STEP_FREE_REQUIREMENT_RE.search(cleaned_for_step_free):
        # Soft preference only when explicitly phrased as "prefer ... if possible" without medical/mobility need
        has_hard_need = bool(
            re.search(
                r"\b(?:wheelchair|mobility|no stairs|cannot do stairs|can'?t do stairs|unable to use stairs|walker|crutches|must have|need|needs|require|requires)\b",
                cleaned_for_step_free,
                re.IGNORECASE,
            )
        )
        if _PREFER_RE.search(cleaned_for_step_free) and not has_hard_need:
            prefer_step_free = True
            # Still treat explicit floor 1 / step-free preference strongly via scoring
        else:
            step_free_required = True

    required_floor: Optional[int] = None
    floor_match = _FLOOR_REQ_RE.search(cleaned_for_step_free)
    if floor_match:
        fl = int(floor_match.group(1))
        if fl == 1 and step_free_required:
            required_floor = 1
        elif re.search(r"\b(?:must|need|require|only)\b", cleaned_for_step_free, re.IGNORECASE):
            required_floor = fl

    prefer_quiet = bool(_QUIET_RE.search(low))
    min_size = {1: "single", 2: "double", 3: "family"}[min_rank]
    return BookingRequirements(
        min_size=min_size,
        step_free_required=step_free_required,
        prefer_step_free=prefer_step_free,
        required_floor=required_floor,
        prefer_quiet=prefer_quiet,
    )


def is_room_eligible(
    room: Room,
    booking: Booking,
    req: BookingRequirements,
    state: HotelState,
    reserved_room_ids: Optional[set[str]] = None,
) -> bool:
    if reserved_room_ids and room.room_id in reserved_room_ids:
        return False
    if room.out_of_service or room.status in OUT_OF_SERVICE_STATUSES:
        return False
    if state.room_has_open_blocking_repair(room.room_id):
        return False
    if state.is_room_occupied(room.room_id):
        return False
    if state.is_room_reserved(room.room_id, ignore_booking_id=booking.booking_id):
        return False
    if room.clean_status != "clean" or room.room_id in state.active_cleanings:
        return False
    if room.size_rank < ROOM_SIZE_RANK[req.min_size]:
        return False
    if room.capacity is not None and booking.party_size is not None and room.capacity < booking.party_size:
        return False
    if req.step_free_required and not room.is_step_free_floor_one:
        return False
    if req.required_floor is not None and room.floor != req.required_floor:
        return False
    return True


def _assignment_cost(
    room: Room,
    req: BookingRequirements,
    upcoming_step_free_demand: int,
    available_step_free_supply: int,
    upcoming_size_demand: dict[str, int],
    available_size_supply: dict[str, int],
) -> float:
    req_rank = ROOM_SIZE_RANK[req.min_size]
    cost = 0.0

    # Strongly prefer the smallest suitable room
    size_diff = room.size_rank - req_rank
    cost += size_diff * 100.0

    # Preserve scarce room sizes for upcoming bookings that actually need them
    if size_diff > 0:
        demand_for_room_size = upcoming_size_demand.get(room.room_type, 0)
        supply_for_room_size = available_size_supply.get(room.room_type, 0)
        if demand_for_room_size > 0 and supply_for_room_size <= demand_for_room_size:
            cost += 500.0
        elif demand_for_room_size > 0:
            cost += 50.0 * (demand_for_room_size / max(1, supply_for_room_size))

    # Preserve scarce step_free floor-1 rooms for guests who need them
    if room.is_step_free_floor_one and not req.step_free_required:
        if req.prefer_step_free:
            cost += -15.0 if available_step_free_supply > upcoming_step_free_demand else 400.0
        elif available_step_free_supply <= upcoming_step_free_demand and upcoming_step_free_demand > 0:
            cost += 1000.0
        else:
            cost += 60.0

    # Soft preferences
    if req.prefer_quiet:
        if room.quiet is True:
            cost -= 20.0
        elif room.quiet is False:
            cost += 20.0

    return cost


def plan_room_assignments(
    state: HotelState,
    ledger: ActionLedger,
) -> list[tuple[Booking, Room, str]]:
    """Select free, clean rooms for arriving unassigned guests.

    Uses exact backtracking search on small simultaneous arrival batches and
    scarcity-ordered greedy matching on larger batches. Never moves already
    assigned guests and never creates duplicate assignments.
    """
    ready_bookings: list[tuple[Booking, BookingRequirements]] = []
    upcoming_bookings: list[tuple[Booking, BookingRequirements]] = []

    for b in state.bookings.values():
        if b.cancelled or b.status in CHECKED_OUT_BOOKING_STATUSES:
            continue
        if b.room_id:
            continue  # Already assigned — avoid unnecessary moves!
        if ledger.has_active_or_ambiguous("assign_room", b.booking_id):
            continue
        req = parse_booking_requirements(b)
        if b.needs_room or b.status in ARRIVING_BOOKING_STATUSES or b.status == "checked_in":
            ready_bookings.append((b, req))
        else:
            upcoming_bookings.append((b, req))

    if not ready_bookings:
        return []

    # Sort strictest constraints and earliest arrival first
    ready_bookings.sort(
        key=lambda pair: (
            0 if pair[1].step_free_required else 1,
            0 if pair[1].required_floor is not None else 1,
            -ROOM_SIZE_RANK[pair[1].min_size],
            pair[0].arrival_time or datetime.max.replace(tzinfo=timezone.utc),
            pair[0].booking_id,
        )
    )

    candidate_rooms = [
        rm
        for rm in state.rooms.values()
        if not rm.out_of_service
        and rm.status not in OUT_OF_SERVICE_STATUSES
        and rm.clean_status == "clean"
        and rm.room_id not in state.active_cleanings
        and not state.room_has_open_blocking_repair(rm.room_id)
        and not state.is_room_occupied(rm.room_id)
        and not state.is_room_reserved(rm.room_id)
    ]

    if not candidate_rooms:
        return []

    # Compute future scarcity from upcoming unassigned bookings
    upcoming_step_free_demand = sum(1 for _, r in upcoming_bookings if r.step_free_required)
    upcoming_size_demand: dict[str, int] = collections.Counter(r.min_size for _, r in upcoming_bookings)
    available_step_free_supply = sum(1 for rm in candidate_rooms if rm.is_step_free_floor_one)
    available_size_supply: dict[str, int] = collections.Counter(rm.room_type for rm in candidate_rooms)

    # Exact optimal matching for small batches (<= 7 arriving guests)
    # Maximize number of assigned guests first, then minimize total cost.
    if len(ready_bookings) <= 7 and len(candidate_rooms) <= 20:
        eligible_lists: list[list[tuple[Room, float]]] = []
        for b, req in ready_bookings:
            # Demand from other ready bookings plus upcoming bookings
            other_sf_demand = upcoming_step_free_demand
            opts: list[tuple[Room, float]] = []
            for rm in candidate_rooms:
                if is_room_eligible(rm, b, req, state):
                    c = _assignment_cost(
                        rm,
                        req,
                        other_sf_demand,
                        available_step_free_supply,
                        upcoming_size_demand,
                        available_size_supply,
                    )
                    opts.append((rm, c))
            opts.sort(key=lambda x: (x[1], x[0].room_id))
            eligible_lists.append(opts)

        best_score: tuple[int, float] = (-1, float("inf"))
        best_choice: list[Optional[Room]] = [None] * len(ready_bookings)
        used: set[str] = set()
        current: list[Optional[Room]] = [None] * len(ready_bookings)

        # Quick upper-bound pruning
        total_n = len(ready_bookings)

        def dfs(idx: int, assigned_count: int, total_cost: float) -> None:
            nonlocal best_score, best_choice
            if assigned_count + (total_n - idx) < best_score[0]:
                return
            if idx == total_n:
                score = (assigned_count, -total_cost)
                if score > (best_score[0], -best_score[1]):
                    best_score = (assigned_count, total_cost)
                    best_choice = list(current)
                return

            opts = eligible_lists[idx]
            tried = False
            for rm, c in opts[:6]:  # Top 6 ranked options per guest keep search fast
                if rm.room_id in used:
                    continue
                tried = True
                used.add(rm.room_id)
                current[idx] = rm
                dfs(idx + 1, assigned_count + 1, total_cost + c)
                used.remove(rm.room_id)
                current[idx] = None

            # Also explore leaving guest unassigned if it enables assigning a stricter guest
            if not tried or assigned_count + (total_n - idx - 1) >= best_score[0]:
                dfs(idx + 1, assigned_count, total_cost)

        dfs(0, 0, 0.0)
        results: list[tuple[Booking, Room, str]] = []
        for (b, req), rm in zip(ready_bookings, best_choice):
            if rm is not None:
                reason = _format_assignment_reason(rm, req)
                results.append((b, rm, reason))
        return results

    # Greedy scarcity-ordered fallback for larger batches
    results = []
    reserved: set[str] = set()
    rem_sf_supply = available_step_free_supply
    rem_size_supply = dict(available_size_supply)
    total_sf_demand = upcoming_step_free_demand + sum(1 for _, r in ready_bookings if r.step_free_required)

    for b, req in ready_bookings:
        if req.step_free_required:
            total_sf_demand = max(0, total_sf_demand - 1)
        opts = [
            (
                rm,
                _assignment_cost(
                    rm, req, total_sf_demand, rem_sf_supply, upcoming_size_demand, rem_size_supply
                ),
            )
            for rm in candidate_rooms
            if is_room_eligible(rm, b, req, state, reserved_room_ids=reserved)
        ]
        if not opts:
            continue
        opts.sort(key=lambda x: (x[1], x[0].room_id))
        chosen = opts[0][0]
        reserved.add(chosen.room_id)
        if chosen.is_step_free_floor_one:
            rem_sf_supply = max(0, rem_sf_supply - 1)
        rem_size_supply[chosen.room_type] = max(0, rem_size_supply.get(chosen.room_type, 0) - 1)
        results.append((b, chosen, _format_assignment_reason(chosen, req)))
    return results


def _format_assignment_reason(room: Room, req: BookingRequirements) -> str:
    parts = [f"size={room.room_type}(req>={req.min_size})"]
    if req.step_free_required:
        parts.append("step_free_floor_1_required")
    elif room.is_step_free_floor_one:
        parts.append("step_free_used_fallback")
    if req.prefer_quiet and room.quiet:
        parts.append("quiet_matched")
    return ", ".join(parts)


# ---------------------------------------------------------------------------
# Cleaning & Repair Planners
# ---------------------------------------------------------------------------

def plan_cleanings(state: HotelState, ledger: ActionLedger) -> list[tuple[Room, Optional[datetime], str]]:
    """Schedule up to CLEANING_CAPACITY (2) concurrent 30-min room cleanings."""
    available_slots = max(0, CLEANING_CAPACITY - len(state.active_cleanings))
    if available_slots <= 0:
        return []

    # Check if upcoming unassigned guests need step_free or specific room types
    upcoming_reqs = [
        parse_booking_requirements(b)
        for b in state.bookings.values()
        if not b.cancelled and b.status not in CHECKED_OUT_BOOKING_STATUSES and not b.room_id
    ]
    sf_needed = any(r.step_free_required for r in upcoming_reqs)
    size_demand = collections.Counter(r.min_size for r in upcoming_reqs)

    candidates: list[tuple[tuple[Any, ...], Room, Optional[datetime], str]] = []
    for rm in state.rooms.values():
        if rm.clean_status != "dirty":
            continue
        if rm.room_id in state.active_cleanings:
            continue
        # Never clean an occupied room!
        if state.is_room_occupied(rm.room_id):
            continue
        base_ts = rm.checkout_time or rm.dirty_since or state.hotel_time
        key_id = _cleaning_action_key(rm.room_id, base_ts)
        if not ledger.can_attempt(key_id):
            continue
        if ledger.has_active_or_ambiguous("clean_room", rm.room_id):
            # Allow re-cleaning only if room became dirty from a *new* checkout after previous success
            latest_key_rec = ledger.records.get(key_id)
            if latest_key_rec is not None or any(
                rec.action_type == "clean_room"
                and rec.target == rm.room_id
                and rec.status in {"pending", "ambiguous"}
                for rec in ledger.records.values()
            ):
                continue

        deadline = add_hotel_minutes(base_ts, CLEANING_DEADLINE_MIN)
        demand_priority = 0 if (sf_needed and rm.is_step_free_floor_one) else (1 if size_demand.get(rm.room_type, 0) > 0 else 2)
        sort_key = (
            deadline or datetime.max.replace(tzinfo=timezone.utc),
            demand_priority,
            rm.room_id,
        )
        reason = f"deadline={format_hotel_time(deadline)}"
        if demand_priority == 0:
            reason += ", step_free_needed"
        candidates.append((sort_key, rm, deadline, reason))

    candidates.sort(key=lambda x: x[0])
    return [(rm, deadline, reason) for _, rm, deadline, reason in candidates[:available_slots]]


def _cleaning_action_key(room_id: str, checkout_or_dirty_time: Optional[datetime]) -> str:
    stamp = checkout_or_dirty_time.isoformat() if checkout_or_dirty_time else "unknown"
    return f"clean:{room_id}:{stamp}"


def plan_repairs(state: HotelState, ledger: ActionLedger) -> list[tuple[RepairIssue, Optional[datetime], str]]:
    """Dispatch at most REPAIR_CAPACITY (1) concurrent 45-min repair job."""
    available_slots = max(0, REPAIR_CAPACITY - len(state.active_repairs))
    if available_slots <= 0:
        return []

    candidates: list[tuple[tuple[Any, ...], RepairIssue, Optional[datetime], str]] = []
    for issue in state.repairs.values():
        if issue.status != "open":
            continue
        if issue.issue_id in state.active_repairs:
            continue
        if ledger.has_active_or_ambiguous("dispatch_repair", issue.issue_id):
            continue
        deadline = add_hotel_minutes(issue.reported_at or state.hotel_time, REPAIR_DEADLINE_MIN)
        sort_key = (
            0 if issue.urgent else 1,
            deadline or datetime.max.replace(tzinfo=timezone.utc),
            0 if issue.blocks_room else 1,
            issue.issue_id,
        )
        reason = f"deadline={format_hotel_time(deadline)}, urgent={issue.urgent}"
        candidates.append((sort_key, issue, deadline, reason))

    candidates.sort(key=lambda x: x[0])
    return [(issue, deadline, reason) for _, issue, deadline, reason in candidates[:available_slots]]


# ---------------------------------------------------------------------------
# Guest Message Classification, Escalation & Factual Replies
# ---------------------------------------------------------------------------

_SAFETY_RE = re.compile(
    r"\b(?:smoke|fire|burning|sparks?|gas\s*smell|smell(?:s)?\s+gas|carbon\s*monoxide|co\s*alarm|"
    r"electric\s*shock|shocked|sparking|flood(?:ing|ed)?|water\s+(?:near|in)\s+outlet|"
    r"intruder|break[- ]?in|broken\s+into|assault|threat(?:ened|ening)?|weapon|violence|"
    r"emergency|ambulance|injured|bleeding|unconscious|chest\s+pain|allergic\s+reaction|"
    r"stuck\s+in\s+(?:the\s+)?(?:elevator|lift)|locked\s+inside|trapped|unsafe|danger|hazard|"
    r"door\s+won'?t\s+lock|lock\s+is\s+broken)\b",
    re.IGNORECASE,
)

_TOPIC_PATTERNS: dict[str, re.Pattern[str]] = {
    "safety": _SAFETY_RE,
    "refund": re.compile(
        r"\b(?:refund|money\s+back|reimburs\w*|compensat\w*|credit\s+back|chargeback|"
        r"waive\s+(?:the\s+)?(?:charge|fee|night)|overcharg\w*|dispute\s+(?:the\s+)?charge)\b",
        re.IGNORECASE,
    ),
    "room_problem": re.compile(
        r"\b(?:broken|not\s+working|doesn'?t\s+work|isn'?t\s+working|out\s+of\s+order|malfunction|"
        r"air\s*con\w*|\bac\b|heat(?:ing|er)|no\s+hot\s+water|cold\s+water|shower|toilet|flush|"
        r"sink|drain|leak(?:ing|s)?|drip(?:ping)?|tv|television|remote|wifi|wi-fi|internet|"
        r"light(?:s)?|lamp|bulb|outlet|socket|power|window|curtain|blind|bed|mattress|pillow|"
        r"sheet(?:s)?|stain(?:ed)?|dirty|mess|hair|towel(?:s)?|housekeeping|smell(?:s)?|odor|odour|"
        r"bug(?:s)?|ant(?:s)?|cockroach|insect|mouse|pest|fridge|refrigerator|kettle|key\s*card|"
        r"door\s+stuck|lock)\b",
        re.IGNORECASE,
    ),
    "noise": re.compile(
        r"\b(?:noise|noisy|loud|party|partying|music|shout(?:ing)?|scream(?:ing)?|bang(?:ing)?|"
        r"bark(?:ing)?|stomp(?:ing)?|neighbo(?:u)?r(?:s)?|construction|drill(?:ing)?|"
        r"can'?t\s+sleep|cannot\s+sleep|kept\s+awake|disturb(?:ing|ance))\b",
        re.IGNORECASE,
    ),
    "late_arrival": re.compile(
        r"\b(?:late\s+arrival|arriv(?:e|ing)\s+late|running\s+late|check[- ]?in\s+late|"
        r"late\s+check[- ]?in|flight\s+(?:is\s+)?delayed|delayed\s+flight|train\s+delayed|"
        r"after\s+midnight|past\s+midnight|late\s+tonight|very\s+late)\b",
        re.IGNORECASE,
    ),
    "early_checkin": re.compile(
        r"\b(?:early\s+check[- ]?in|early\s+arrival|arriv(?:e|ing)\s+early|"
        r"check[- ]?in\s+early|drop\s+(?:off\s+)?(?:our\s+|my\s+)?bags?\s+early|"
        r"luggage\s+early|before\s+check[- ]?in)\b",
        re.IGNORECASE,
    ),
    "lost_property": re.compile(
        r"\b(?:lost|left\s+behind|left\s+(?:my|our)\s+\w+|forgot|forgotten|misplaced|"
        r"missing\s+(?:my|our)|found\s+my)\b",
        re.IGNORECASE,
    ),
    "question": re.compile(
        r"(?:\?|\b(?:what\s+time|when\s+(?:is|does|can)|where\s+(?:is|can)|how\s+(?:do|can|to)|"
        r"is\s+there|do\s+you\s+(?:have|offer|allow)|could\s+you\s+(?:tell|let|confirm)|"
        r"can\s+(?:i|we)|breakfast|parking|check[- ]?out\s+time|address|directions|policy|"
        r"gym|pool|luggage\s+storage|pet(?:s)?)\b)",
        re.IGNORECASE,
    ),
}


def _has_safety_risk(text: str) -> bool:
    return bool(_SAFETY_RE.search(text or ""))


def classify_message_topics(body: str) -> list[str]:
    """Return every applicable topic from the API's canonical topic list."""
    text = body or ""
    matched: list[str] = []
    for topic in VALID_TOPICS:
        pattern = _TOPIC_PATTERNS[topic]
        if pattern.search(text):
            matched.append(topic)
    if not matched:
        matched.append("question")
    return matched


def should_escalate_message(topics: list[str]) -> bool:
    """Set escalate=True ONLY for refund requests or safety risks."""
    return any(t in ESCALATE_TOPICS for t in topics)


def draft_message_reply(message: GuestMessage, topics: list[str], escalate: bool) -> str:
    """Compose a concise, factual reply without promising refunds or inventing facts."""
    lines: list[str] = ["Hello,"]

    if "safety" in topics:
        lines.append(
            "Thank you for alerting us immediately. Your safety is our top priority. "
            "We have escalated this message urgently to our on-duty team for immediate attention. "
            "If you are in immediate danger, please move to a safe location and contact local emergency services."
        )
    if "room_problem" in topics:
        lines.append(
            "We are sorry to hear about the issue in your room. "
            "We have logged this report and our team will look into it as soon as possible."
        )
    if "noise" in topics:
        lines.append(
            "We are sorry for the noise disturbance. "
            "We have noted your message so our team can review the situation."
        )
    if "late_arrival" in topics:
        lines.append(
            "Thank you for letting us know about your late arrival. "
            "We have noted your update for the reception team."
        )
    if "early_checkin" in topics:
        lines.append(
            "Thank you for reaching out about an early check-in. "
            "We have noted your request for our team to review based on room availability; "
            "we cannot confirm early availability right now."
        )
    if "lost_property" in topics:
        lines.append(
            "We are sorry to hear you may be missing an item. "
            "We have logged your lost-property report so our team can check and follow up with you."
        )
    if "refund" in topics:
        lines.append(
            "We have received your refund request and escalated it to management for review. "
            "Please note that we cannot confirm or promise a refund here, and our team will follow up directly."
        )
    if "question" in topics and not (set(topics) - {"question"}):
        lines.append(
            "Thank you for your message. We have forwarded your question to our team "
            "so we can reply with accurate details."
        )
    elif "question" in topics:
        lines.append("Our team will also follow up on your question with accurate details.")

    if escalate:
        lines.append("This matter has been escalated to our team.")
    lines.append("Thank you for your patience.")
    return " ".join(lines)


def plan_message_replies(
    state: HotelState,
    ledger: ActionLedger,
) -> list[tuple[GuestMessage, list[str], bool, str, Optional[datetime]]]:
    """Plan at most one reply per unreplied message, prioritizing safety issues."""
    planned: list[tuple[tuple[Any, ...], GuestMessage, list[str], bool, str, Optional[datetime]]] = []
    for msg in state.messages.values():
        if msg.replied:
            continue
        if ledger.has_active_or_ambiguous("reply_message", msg.message_id):
            continue
        topics = classify_message_topics(msg.body)
        escalate = should_escalate_message(topics)
        deadline_min = SAFETY_MESSAGE_DEADLINE_MIN if "safety" in topics else MESSAGE_DEADLINE_MIN
        deadline = add_hotel_minutes(msg.received_at or state.hotel_time, deadline_min)
        reply_body = draft_message_reply(msg, topics, escalate)
        sort_key = (
            0 if "safety" in topics else 1,
            deadline or datetime.max.replace(tzinfo=timezone.utc),
            msg.message_id,
        )
        planned.append((sort_key, msg, topics, escalate, reply_body, deadline))

    planned.sort(key=lambda x: x[0])
    return [(msg, topics, escalate, body, deadline) for _, msg, topics, escalate, body, deadline in planned]


# ---------------------------------------------------------------------------
# Notice Handling (Safe Allowlist Only)
# ---------------------------------------------------------------------------

ALLOWED_NOTICE_ACTION_TYPES: frozenset[str] = frozenset(
    {"assign_room", "clean_room", "dispatch_repair", "reply_message"}
)


def evaluate_notice_action(notice: Notice) -> Optional[dict[str, Any]]:
    """Return an executable action ONLY when instructions and API action are explicit and supported."""
    payload = notice.action_payload
    if not isinstance(payload, dict):
        return None
    action_type = str(payload.get("type") or payload.get("action_type") or "").strip().lower()
    if action_type not in ALLOWED_NOTICE_ACTION_TYPES:
        return None
    if payload.get("auto_execute") is not True and payload.get("confirmed") is not True:
        # Require explicit clarity before auto-executing notice-driven actions
        return None
    if action_type == "assign_room":
        if payload.get("booking_id") and payload.get("room_id"):
            return {"type": action_type, "booking_id": str(payload["booking_id"]), "room_id": str(payload["room_id"])}
    elif action_type == "clean_room":
        if payload.get("room_id"):
            return {"type": action_type, "room_id": str(payload["room_id"]), "reason": str(payload.get("reason") or "notice")}
    elif action_type == "dispatch_repair":
        if payload.get("room_id") and payload.get("issue_id"):
            return {
                "type": action_type,
                "room_id": str(payload["room_id"]),
                "issue_id": str(payload["issue_id"]),
                "description": str(payload.get("description") or ""),
            }
    elif action_type == "reply_message":
        if payload.get("message_id") and payload.get("body"):
            topics = [t for t in payload.get("topics", []) if t in VALID_TOPICS]
            if not topics:
                topics = classify_message_topics(str(payload["body"]))
            escalate = should_escalate_message(topics)
            return {
                "type": action_type,
                "message_id": str(payload["message_id"]),
                "body": str(payload["body"]),
                "topics": topics,
                "escalate": escalate,
            }
    return None


def format_notice_banner(notice: Notice, hotel_time: Optional[datetime]) -> str:
    remaining = hotel_minutes_between(hotel_time, notice.deadline) if notice.deadline else None
    deadline_str = format_hotel_time(notice.deadline)
    if remaining is not None:
        deadline_str += f" ({remaining:.0f} hotel min remaining)"
    lines = [
        "=" * 72,
        f"NOTICE [{notice.severity.upper()}] ID={notice.notice_id} | {notice.title}",
        f"DEADLINE (hotel_time): {deadline_str}",
        "-" * 72,
        notice.body or "(no details provided)",
    ]
    if notice.action_payload:
        lines.append(f"Suggested action metadata: {json.dumps(notice.action_payload, sort_keys=True)}")
    lines.append("Commands: 'ack " + notice.notice_id + "' | 'pause' | 'manual' | 'status'")
    lines.append("=" * 72)
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Agent Orchestrator & Human Intervention Controller
# ---------------------------------------------------------------------------

class HotelAgent:
    """Main polling and decision loop with safe human intervention controls."""

    def __init__(
        self,
        client: HotelAPIClient,
        logger: Optional[logging.Logger] = None,
        dry_run: bool = False,
        manual_approval: bool = False,
        poll_interval: float = 1.0,
        state_file: Optional[Path] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.client = client
        self.logger = logger or logging.getLogger("hotel_agent")
        self.dry_run = dry_run
        self.manual_approval = manual_approval
        self.paused = False
        self.stop_requested = False
        self.poll_interval = max(0.25, poll_interval)
        self.state_file = state_file
        self._sleep = sleep_fn

        self.state = HotelState(logger=self.logger)
        self.ledger = ActionLedger()
        self.command_queue: queue.Queue[str] = queue.Queue()
        self.pending_approvals: dict[str, PendingApproval] = {}
        self._approval_seq = itertools.count(1)

        if self.state_file and self.state_file.exists():
            self._load_state_file()

    # -- Persistence (cursor + action ledger only, never secrets) -----------

    def _load_state_file(self) -> None:
        if not self.state_file:
            return
        try:
            data = json.loads(self.state_file.read_text(encoding="utf-8"))
            self.state.event_cursor = data.get("event_cursor")
            self.state.seen_event_ids = set(data.get("seen_event_ids", []))
            self.ledger.load_dict(data.get("ledger", {}))
            self.logger.info(
                "Loaded state from %s (cursor=%s, ledger_entries=%d)",
                self.state_file,
                self.state.event_cursor,
                len(self.ledger.records),
            )
        except Exception as exc:
            self.logger.warning("Could not load state file %s: %s", self.state_file, exc)

    def _save_state_file(self) -> None:
        if not self.state_file:
            return
        try:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            data = {
                "day_id": self.state.day_id,
                "event_cursor": self.state.event_cursor,
                "seen_event_ids": sorted(self.state.seen_event_ids),
                "ledger": self.ledger.to_dict(),
            }
            tmp = self.state_file.with_suffix(".tmp")
            tmp.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")
            tmp.replace(self.state_file)
        except Exception as exc:
            self.logger.warning("Could not save state file %s: %s", self.state_file, exc)

    # -- Reconciliation for Ambiguous POSTs ---------------------------------

    def reconcile_ambiguous_actions(self) -> None:
        """Check authoritative state/events to resolve ambiguous POST outcomes."""
        for rec in list(self.ledger.ambiguous_records()):
            resolved = False
            if rec.action_type == "assign_room":
                bid = rec.target
                expected_room = rec.payload.get("room_id")
                b = self.state.bookings.get(bid)
                if b is not None and b.room_id == expected_room:
                    self.ledger.resolve(rec.key, "succeeded", f"Confirmed in state: booking {bid} -> room {expected_room}")
                    resolved = True
            elif rec.action_type == "clean_room":
                rid = rec.target
                rm = self.state.rooms.get(rid)
                if rm is not None and (rm.clean_status in {"clean", "cleaning"} or rid in self.state.active_cleanings):
                    self.ledger.resolve(rec.key, "succeeded", f"Confirmed in state: room {rid} is {rm.clean_status}")
                    resolved = True
            elif rec.action_type == "dispatch_repair":
                iid = rec.target
                issue = self.state.repairs.get(iid)
                if issue is not None and (issue.status in {"in_progress", "completed"} or iid in self.state.active_repairs):
                    self.ledger.resolve(rec.key, "succeeded", f"Confirmed in state: repair {iid} is {issue.status}")
                    resolved = True
            elif rec.action_type == "reply_message":
                mid = rec.target
                msg = self.state.messages.get(mid)
                if msg is not None and msg.replied:
                    self.ledger.resolve(rec.key, "succeeded", f"Confirmed in state: message {mid} marked replied")
                    resolved = True

            if resolved:
                self.logger.info("Reconciled ambiguous action %s -> succeeded.", rec.key)

    # -- Polling & Single Tick ----------------------------------------------

    def poll_once(self) -> None:
        """Poll GET endpoints, update authoritative state, handle notices, and act."""
        self.process_commands()
        if self.stop_requested:
            return

        status = self.client.fetch_status()
        self.state.apply_status(status)

        rooms_payload = self.client.fetch_rooms()
        self.state.apply_rooms_snapshot(rooms_payload)

        bookings_payload = self.client.fetch_bookings()
        self.state.apply_bookings_report(bookings_payload)

        events, next_cursor = self.client.fetch_events_paginated(after=self.state.event_cursor)
        applied_count = 0
        for ev in events:
            if self.state.apply_event(ev):
                applied_count += 1
        if next_cursor is not None:
            self.state.event_cursor = next_cursor

        self.state.reconcile_jobs()
        self.reconcile_ambiguous_actions()
        self._display_notices()

        if applied_count:
            self.logger.info(
                "hotel_time=%s | Applied %d event(s) (cursor=%s)",
                format_hotel_time(self.state.hotel_time),
                applied_count,
                self.state.event_cursor,
            )

        if self.state.day_ended:
            self.logger.info(
                "Day has ended (status=%s, hotel_time=%s). Stopping agent cleanly.",
                self.state.day_status,
                format_hotel_time(self.state.hotel_time),
            )
            self.stop_requested = True
            self._save_state_file()
            return

        if not self.paused:
            self._execute_decisions()
        else:
            self.logger.debug("Agent is paused; skipping automatic actions.")

        self._save_state_file()

    def _display_notices(self) -> None:
        for notice in self.state.notices.values():
            if notice.acknowledged:
                continue
            if not notice.displayed:
                notice.displayed = True
                print("\n" + format_notice_banner(notice, self.state.hotel_time) + "\n", flush=True)
                self.logger.warning(
                    "NOTICE id=%s severity=%s deadline=%s title=%r",
                    notice.notice_id,
                    notice.severity,
                    format_hotel_time(notice.deadline),
                    notice.title,
                )
            elif notice.deadline is not None and not notice.warned_deadline:
                rem = hotel_minutes_between(self.state.hotel_time, notice.deadline)
                if rem is not None and rem <= 30.0:
                    notice.warned_deadline = True
                    print("\n" + format_notice_banner(notice, self.state.hotel_time) + "\n", flush=True)
                    self.logger.warning(
                        "NOTICE DEADLINE APPROACHING id=%s remaining=%.0f hotel min",
                        notice.notice_id,
                        rem,
                    )

            if not notice.action_executed and not self.paused:
                action = evaluate_notice_action(notice)
                if action is not None:
                    self._schedule_notice_action(notice, action)

    def _execute_decisions(self) -> None:
        # 1. Reply to guest messages (safety first — 30 hotel min SLA!)
        for msg, topics, escalate, body, deadline in plan_message_replies(self.state, self.ledger):
            key = f"reply:{msg.message_id}"
            desc = (
                f"Reply to msg {msg.message_id} topics={topics} escalate={escalate} "
                f"deadline={format_hotel_time(deadline)}"
            )
            self._submit_or_queue(
                key=key,
                action_type="reply_message",
                target=msg.message_id,
                description=desc,
                deadline=deadline,
                fn=lambda m=msg, t=topics, e=escalate, b=body, k=key: self._do_reply_message(k, m, t, e, b),
            )

        # 2. Assign arriving guests to free, clean rooms
        for booking, room, reason in plan_room_assignments(self.state, self.ledger):
            key = f"assign:{booking.booking_id}:{room.room_id}"
            desc = f"Assign booking {booking.booking_id} -> room {room.room_id} ({reason})"
            self._submit_or_queue(
                key=key,
                action_type="assign_room",
                target=booking.booking_id,
                description=desc,
                deadline=booking.arrival_time,
                fn=lambda b=booking, r=room, k=key, rs=reason: self._do_assign_room(k, b, r, rs),
            )

        # 3. Schedule room cleanings (max 2 concurrent, 30 hotel min each, within 4 hotel hr)
        for room, deadline, reason in plan_cleanings(self.state, self.ledger):
            base_ts = room.checkout_time or room.dirty_since or self.state.hotel_time
            key = _cleaning_action_key(room.room_id, base_ts)
            desc = f"Clean room {room.room_id} ({reason})"
            self._submit_or_queue(
                key=key,
                action_type="clean_room",
                target=room.room_id,
                description=desc,
                deadline=deadline,
                fn=lambda r=room, d=deadline, k=key, rs=reason: self._do_clean_room(k, r, d, rs),
            )

        # 4. Dispatch repairs (max 1 concurrent, 45 hotel min each, within 2 hotel hr)
        for issue, deadline, reason in plan_repairs(self.state, self.ledger):
            key = f"repair:{issue.issue_id}"
            desc = f"Dispatch repair {issue.issue_id} room={issue.room_id} ({reason})"
            self._submit_or_queue(
                key=key,
                action_type="dispatch_repair",
                target=issue.issue_id,
                description=desc,
                deadline=deadline,
                fn=lambda i=issue, d=deadline, k=key, rs=reason: self._do_dispatch_repair(k, i, d, rs),
            )

    def _schedule_notice_action(self, notice: Notice, action: dict[str, Any]) -> None:
        atype = action["type"]
        key = f"notice:{notice.notice_id}:{atype}"
        if not self.ledger.can_attempt(key):
            return
        desc = f"Notice {notice.notice_id} explicit action {atype}: {action}"

        def _run() -> None:
            if atype == "assign_room":
                res = self.client.assign_room(action["booking_id"], action["room_id"])
            elif atype == "clean_room":
                res = self.client.schedule_cleaning(action["room_id"], reason=action["reason"])
            elif atype == "dispatch_repair":
                res = self.client.dispatch_repair(action["room_id"], action["issue_id"], action["description"])
            elif atype == "reply_message":
                res = self.client.reply_message(action["message_id"], action["body"], action["topics"], action["escalate"])
            else:
                return
            self.ledger.record_result(key, res)
            if res.outcome == PostOutcome.SUCCEEDED:
                notice.action_executed = True
            self.logger.info("Notice action %s -> %s", key, res.outcome.value)

        self._submit_or_queue(
            key=key,
            action_type="notice_action",
            target=notice.notice_id,
            description=desc,
            deadline=notice.deadline,
            fn=_run,
        )

    def _submit_or_queue(
        self,
        key: str,
        action_type: str,
        target: str,
        description: str,
        deadline: Optional[datetime],
        fn: Callable[[], None],
    ) -> None:
        if self.dry_run:
            self.logger.info("[DRY-RUN] Would execute: %s", description)
            return
        if self.manual_approval:
            if any(p.action_key == key for p in self.pending_approvals.values()):
                return
            aid = str(next(self._approval_seq))
            self.pending_approvals[aid] = PendingApproval(
                approval_id=aid,
                action_key=key,
                action_type=action_type,
                description=description,
                execute_fn=fn,
                deadline=deadline,
            )
            self.logger.info("[APPROVAL #%s NEEDED] %s (type 'approve %s' or 'reject %s')", aid, description, aid, aid)
            return
        fn()

    def _do_assign_room(self, key: str, booking: Booking, room: Room, reason: str) -> None:
        if not self.ledger.can_attempt(key):
            return
        payload = {"booking_id": booking.booking_id, "room_id": room.room_id}
        self.ledger.mark_pending(key, "assign_room", booking.booking_id, payload, self.state.hotel_time)
        res = self.client.assign_room(booking.booking_id, room.room_id)
        self.ledger.record_result(key, res)
        if res.outcome == PostOutcome.SUCCEEDED:
            self.state.event_seq += 1
            booking.room_id = room.room_id
            booking.needs_room = False
            booking.last_event_seq = self.state.event_seq
            if self.state.hotel_time is not None:
                booking.last_event_time = self.state.hotel_time
            room.occupied_by = booking.booking_id
            if booking.status in CHECKED_IN_BOOKING_STATUSES:
                room.status = "occupied"
            self.logger.info("ASSIGNED booking=%s room=%s reason=(%s)", booking.booking_id, room.room_id, reason)
        elif res.outcome == PostOutcome.AMBIGUOUS:
            self.logger.error(
                "AMBIGUOUS POST assign_room key=%s booking=%s room=%s error=%s — NOT retrying automatically.",
                key,
                booking.booking_id,
                room.room_id,
                res.error,
            )
        else:
            self.logger.warning(
                "FAILED assign_room key=%s booking=%s room=%s status=%s error=%s",
                key,
                booking.booking_id,
                room.room_id,
                res.status_code,
                res.error,
            )

    def _do_clean_room(self, key: str, room: Room, deadline: Optional[datetime], reason: str) -> None:
        # Final safety check right before POST: never clean an occupied room.
        if self.state.is_room_occupied(room.room_id):
            self.logger.warning("ABORT cleaning room %s: room became occupied!", room.room_id)
            return
        if not self.ledger.can_attempt(key):
            return
        payload = {"room_id": room.room_id, "reason": "checkout"}
        self.ledger.mark_pending(key, "clean_room", room.room_id, payload, self.state.hotel_time)
        res = self.client.schedule_cleaning(room.room_id)
        self.ledger.record_result(key, res)
        if res.outcome == PostOutcome.SUCCEEDED:
            room.clean_status = "cleaning"
            started = self.state.hotel_time or datetime(2026, 1, 1, tzinfo=timezone.utc)
            self.state.active_cleanings[room.room_id] = ActiveJob(
                job_id=key,
                room_id=room.room_id,
                job_type="cleaning",
                started_at=started,
                expected_duration_min=CLEANING_DURATION_MIN,
                deadline=deadline,
            )
            self.logger.info("CLEANING SCHEDULED room=%s (%s)", room.room_id, reason)
        elif res.outcome == PostOutcome.AMBIGUOUS:
            self.logger.error(
                "AMBIGUOUS POST clean_room key=%s room=%s error=%s — NOT retrying automatically.",
                key,
                room.room_id,
                res.error,
            )
        else:
            self.logger.warning("FAILED clean_room key=%s room=%s error=%s", key, room.room_id, res.error)

    def _do_dispatch_repair(self, key: str, issue: RepairIssue, deadline: Optional[datetime], reason: str) -> None:
        if not self.ledger.can_attempt(key):
            return
        payload = {"room_id": issue.room_id, "issue_id": issue.issue_id, "description": issue.description}
        self.ledger.mark_pending(key, "dispatch_repair", issue.issue_id, payload, self.state.hotel_time)
        res = self.client.dispatch_repair(issue.room_id, issue.issue_id, issue.description)
        self.ledger.record_result(key, res)
        if res.outcome == PostOutcome.SUCCEEDED:
            issue.status = "in_progress"
            started = self.state.hotel_time or datetime(2026, 1, 1, tzinfo=timezone.utc)
            self.state.active_repairs[issue.issue_id] = ActiveJob(
                job_id=issue.issue_id,
                room_id=issue.room_id,
                job_type="repair",
                started_at=started,
                expected_duration_min=REPAIR_DURATION_MIN,
                deadline=deadline,
                awaiting_completion_event=True,
            )
            self.logger.info("REPAIR DISPATCHED issue=%s room=%s (%s)", issue.issue_id, issue.room_id, reason)
        elif res.outcome == PostOutcome.AMBIGUOUS:
            self.logger.error(
                "AMBIGUOUS POST dispatch_repair key=%s issue=%s error=%s — NOT retrying automatically.",
                key,
                issue.issue_id,
                res.error,
            )
        else:
            self.logger.warning("FAILED dispatch_repair key=%s issue=%s error=%s", key, issue.issue_id, res.error)

    def _do_reply_message(
        self,
        key: str,
        msg: GuestMessage,
        topics: list[str],
        escalate: bool,
        body: str,
    ) -> None:
        if not self.ledger.can_attempt(key):
            return
        payload = {"message_id": msg.message_id, "topics": topics, "escalate": escalate, "body": body}
        self.ledger.mark_pending(key, "reply_message", msg.message_id, payload, self.state.hotel_time)
        res = self.client.reply_message(msg.message_id, body, topics, escalate)
        self.ledger.record_result(key, res)
        if res.outcome == PostOutcome.SUCCEEDED:
            msg.replied = True
            msg.replied_at = self.state.hotel_time
            msg.topics = topics
            msg.escalate = escalate
            self.logger.info(
                "REPLIED msg=%s topics=%s escalate=%s",
                msg.message_id,
                topics,
                escalate,
            )
        elif res.outcome == PostOutcome.AMBIGUOUS:
            self.logger.error(
                "AMBIGUOUS POST reply_message key=%s msg=%s error=%s — NOT retrying automatically.",
                key,
                msg.message_id,
                res.error,
            )
        else:
            self.logger.warning("FAILED reply_message key=%s msg=%s error=%s", key, msg.message_id, res.error)

    # -- Safe Human Intervention Commands -----------------------------------

    def enqueue_command(self, line: str) -> None:
        stripped = line.strip()
        if stripped:
            self.command_queue.put(stripped)

    def process_commands(self) -> None:
        while True:
            try:
                cmd_line = self.command_queue.get_nowait()
            except queue.Empty:
                break
            self._handle_command(cmd_line)

    def _handle_command(self, cmd_line: str) -> None:
        parts = cmd_line.split()
        cmd = parts[0].lower()

        if cmd == "help":
            print(
                "Commands: status | pause | resume | auto | manual | notices | ack <notice_id> | "
                "approve <id> | reject <id> | ambiguous | resolve <action_key> <done|failed> | quit",
                flush=True,
            )
        elif cmd == "pause":
            self.paused = True
            self.logger.info("PAUSED by operator. Polling continues; automatic POSTs halted.")
        elif cmd == "resume":
            self.paused = False
            self.logger.info("RESUMED by operator.")
        elif cmd == "manual":
            self.manual_approval = True
            self.logger.info("Switched to MANUAL APPROVAL mode.")
        elif cmd == "auto":
            self.manual_approval = False
            self.logger.info("Switched to AUTO mode.")
        elif cmd == "status":
            self._print_status()
        elif cmd == "notices":
            active = [n for n in self.state.notices.values() if not n.acknowledged]
            if not active:
                print("No unacknowledged notices.", flush=True)
            for n in active:
                print(format_notice_banner(n, self.state.hotel_time), flush=True)
        elif cmd == "ack" and len(parts) >= 2:
            nid = parts[1]
            if nid in self.state.notices:
                self.state.notices[nid].acknowledged = True
                self.logger.info("Notice %s acknowledged by operator.", nid)
            else:
                self.logger.warning("Unknown notice id: %s", nid)
        elif cmd == "approve" and len(parts) >= 2:
            aid = parts[1]
            pending = self.pending_approvals.pop(aid, None)
            if pending is None:
                self.logger.warning("Unknown approval id: %s", aid)
            else:
                self.logger.info("Operator APPROVED #%s: %s", aid, pending.description)
                pending.execute_fn()
        elif cmd == "reject" and len(parts) >= 2:
            aid = parts[1]
            pending = self.pending_approvals.pop(aid, None)
            if pending is None:
                self.logger.warning("Unknown approval id: %s", aid)
            else:
                self.logger.info("Operator REJECTED #%s: %s", aid, pending.description)
        elif cmd == "ambiguous":
            amb = self.ledger.ambiguous_records()
            if not amb:
                print("No ambiguous POST actions.", flush=True)
            for rec in amb:
                print(f"  {rec.key} | {rec.action_type} | target={rec.target} | err={rec.last_error}", flush=True)
        elif cmd == "resolve" and len(parts) >= 3:
            key, outcome = parts[1], parts[2].lower()
            mapped = "succeeded" if outcome == "done" else ("failed_definitive" if outcome == "failed" else "")
            if mapped and self.ledger.resolve(key, mapped):
                self.logger.info("Operator resolved %s -> %s", key, mapped)
            else:
                self.logger.warning("Usage: resolve <action_key> <done|failed>")
        elif cmd in {"quit", "exit", "stop"}:
            self.stop_requested = True
            self.logger.info("Stop requested by operator.")
        else:
            self.logger.warning("Unknown command %r (type 'help' for commands).", cmd_line)

    def _print_status(self) -> None:
        clean_free = sum(
            1
            for rm in self.state.rooms.values()
            if rm.clean_status == "clean" and not self.state.is_room_occupied(rm.room_id) and not rm.out_of_service
        )
        dirty = sum(1 for rm in self.state.rooms.values() if rm.clean_status == "dirty")
        unreplied = sum(1 for m in self.state.messages.values() if not m.replied)
        open_repairs = sum(1 for r in self.state.repairs.values() if r.status == "open")
        open_notices = sum(1 for n in self.state.notices.values() if not n.acknowledged)
        amb = len(self.ledger.ambiguous_records())
        print(
            f"[STATUS] hotel_time={format_hotel_time(self.state.hotel_time)} | day={self.state.day_status} | "
            f"paused={self.paused} | manual={self.manual_approval} | dry_run={self.dry_run}\n"
            f"  rooms_total={len(self.state.rooms)} clean_free={clean_free} dirty={dirty} | "
            f"cleaners_busy={len(self.state.active_cleanings)}/{CLEANING_CAPACITY} | "
            f"repairs_busy={len(self.state.active_repairs)}/{REPAIR_CAPACITY} open_repairs={open_repairs}\n"
            f"  unreplied_msgs={unreplied} | open_notices={open_notices} | "
            f"pending_approvals={len(self.pending_approvals)} | ambiguous_posts={amb}",
            flush=True,
        )

    def run(self, max_polls: Optional[int] = None, enable_stdin: bool = True) -> None:
        """Run the main polling loop until day ends, max_polls reached, or stopped."""
        if enable_stdin and sys.stdin.isatty():
            threading.Thread(target=self._stdin_reader, daemon=True, name="hotel-stdin").start()
            self.logger.info("Interactive intervention enabled. Type 'help' + Enter anytime.")

        polls = 0
        while not self.stop_requested:
            try:
                self.poll_once()
            except APIError as exc:
                self.logger.error("API error during poll: %s", exc)
            except Exception as exc:
                self.logger.exception("Unexpected error during poll: %s", exc)

            polls += 1
            if max_polls is not None and polls >= max_polls:
                self.logger.info("Reached max_polls=%d; stopping cleanly.", max_polls)
                break
            if not self.stop_requested:
                self._sleep(self.poll_interval)

    def _stdin_reader(self) -> None:
        for line in sys.stdin:
            self.enqueue_command(line)
            if line.strip().lower() in {"quit", "exit", "stop"}:
                break


# ---------------------------------------------------------------------------
# Entry Point
# ---------------------------------------------------------------------------

def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Azzurro Hotels management agent")
    parser.add_argument("--dry-run", action="store_true", help="Poll and log decisions without sending POSTs")
    parser.add_argument(
        "--manual-approval",
        action="store_true",
        help="Queue all POST actions for explicit human approval in the terminal",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=float(os.getenv("HOTEL_POLL_INTERVAL", "1.0")),
        help="Seconds between poll cycles (default: 1.0)",
    )
    parser.add_argument("--max-polls", type=int, default=None, help="Stop after N poll cycles")
    parser.add_argument("--no-stdin", action="store_true", help="Disable interactive terminal commands")
    parser.add_argument(
        "--log-file",
        type=Path,
        default=Path(os.getenv("HOTEL_LOG_FILE", "logs/hotel_agent.log")),
        help="Path for redacted decision log file",
    )
    parser.add_argument(
        "--state-file",
        type=Path,
        default=None,
        help="Optional JSON file to persist event cursor and POST ledger",
    )
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    load_dotenv()
    args = build_arg_parser().parse_args(argv)

    api_key = os.getenv("HOTEL_KEY", "").strip()
    base_url = os.getenv("HOTEL_API_BASE_URL", DEFAULT_BASE_URL).strip()
    logger = configure_logging(args.log_file, secret=api_key)

    if not api_key or api_key == "replace-with-your-hotel-key":
        logger.error("HOTEL_KEY is not configured. Copy .env.example to .env and set your real HOTEL_KEY.")
        return 1

    client = HotelAPIClient(api_key=api_key, base_url=base_url, logger=logger)
    agent = HotelAgent(
        client=client,
        logger=logger,
        dry_run=args.dry_run,
        manual_approval=args.manual_approval,
        poll_interval=args.poll_interval,
        state_file=args.state_file,
    )

    def _handle_sigint(signum: int, frame: Any) -> None:
        logger.info("Received signal %d; shutting down cleanly...", signum)
        agent.stop_requested = True

    signal.signal(signal.SIGINT, _handle_sigint)
    signal.signal(signal.SIGTERM, _handle_sigint)

    logger.info(
        "Starting hotel agent (base_url=%s, dry_run=%s, manual_approval=%s, rate_limit<5 req/s).",
        base_url,
        args.dry_run,
        args.manual_approval,
    )
    agent.run(max_polls=args.max_polls, enable_stdin=not args.no_stdin)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
