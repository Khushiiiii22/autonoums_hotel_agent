"""Automated tests for hotel_agent.py using mocked API responses (no live calls)."""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from pathlib import Path
import sys
from unittest.mock import MagicMock

import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import hotel_agent as ha


def dt(hh: int, mm: int = 0) -> datetime:
    return datetime(2026, 6, 1, hh, mm, tzinfo=timezone.utc)


def make_fake_response(status_code: int = 200, json_data=None, text: str | None = None, headers=None) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers or {}
    if text is not None:
        resp.text = text
        if json_data is not None:
            resp.json.return_value = json_data
        else:
            resp.json.side_effect = ValueError("Invalid JSON")
    elif json_data is not None:
        resp.text = "ok"
        resp.json.return_value = json_data
    else:
        resp.text = ""
        resp.json.return_value = {}
    return resp


def make_mock_client(
    status_seq=None,
    rooms_seq=None,
    bookings_seq=None,
    events_seq=None,
    post_fn=None,
) -> MagicMock:
    """Create a mocked HotelAPIClient without touching the network."""
    client = MagicMock(spec=ha.HotelAPIClient)
    status_it = iter(status_seq or [{"hotel_time": "2026-06-01T10:00:00Z", "status": "running"}])
    rooms_it = iter(rooms_seq or [[]])
    bookings_it = iter(bookings_seq or [[]])
    events_it = iter(events_seq or [([], None)])

    last_status = {"hotel_time": "2026-06-01T10:00:00Z", "status": "running"}
    last_rooms = []
    last_bookings = []

    def _next(it, fallback):
        try:
            return next(it)
        except StopIteration:
            return fallback

    client.fetch_status.side_effect = lambda: _next(status_it, last_status)
    client.fetch_rooms.side_effect = lambda: _next(rooms_it, last_rooms)
    client.fetch_bookings.side_effect = lambda: _next(bookings_it, last_bookings)
    client.fetch_events_paginated.side_effect = lambda after=None: _next(events_it, ([], after))

    if post_fn is None:
        client.assign_room.side_effect = lambda b, r: ha.PostResult(ha.PostOutcome.SUCCEEDED, 200, {"ok": True})
        client.schedule_cleaning.side_effect = lambda r, reason="checkout": ha.PostResult(ha.PostOutcome.SUCCEEDED, 200, {"ok": True})
        client.dispatch_repair.side_effect = lambda r, i, d="": ha.PostResult(ha.PostOutcome.SUCCEEDED, 200, {"ok": True})
        client.reply_message.side_effect = lambda m, b, t, e: ha.PostResult(ha.PostOutcome.SUCCEEDED, 200, {"ok": True})
    else:
        client.assign_room.side_effect = lambda b, r: post_fn("assign_room", b, r)
        client.schedule_cleaning.side_effect = lambda r, reason="checkout": post_fn("clean_room", r)
        client.dispatch_repair.side_effect = lambda r, i, d="": post_fn("dispatch_repair", r, i)
        client.reply_message.side_effect = lambda m, b, t, e: post_fn("reply_message", m, b, t, e)

    return client


# ---------------------------------------------------------------------------
# 1. Room Selection & Scarcity Preservation
# ---------------------------------------------------------------------------

def test_prefers_smallest_suitable_room():
    state = ha.HotelState()
    state.hotel_time = dt(14, 0)
    state.rooms = {
        "101": ha.Room("101", room_type="single", floor=2, step_free=False, clean_status="clean"),
        "102": ha.Room("102", room_type="double", floor=2, step_free=False, clean_status="clean"),
        "103": ha.Room("103", room_type="family", floor=2, step_free=False, clean_status="clean"),
    }
    state.bookings = {
        "B1": ha.Booking("B1", status="arriving", room_type="single", party_size=1, needs_room=True),
    }
    ledger = ha.ActionLedger()
    assignments = ha.plan_room_assignments(state, ledger)
    assert len(assignments) == 1
    assert assignments[0][1].room_id == "101"


def test_respects_room_size_hierarchy_and_dirty_or_oos_rooms():
    state = ha.HotelState()
    state.hotel_time = dt(14, 0)
    state.rooms = {
        "101": ha.Room("101", room_type="single", floor=1, step_free=True, clean_status="clean"),
        "201": ha.Room("201", room_type="double", floor=2, step_free=False, clean_status="dirty"),
        "202": ha.Room("202", room_type="family", floor=2, step_free=False, out_of_service=True, status="out_of_service"),
        "301": ha.Room("301", room_type="family", floor=3, step_free=False, clean_status="clean"),
    }
    state.bookings = {
        "B_double": ha.Booking("B_double", status="arriving", room_type="double", party_size=2, needs_room=True),
    }
    assignments = ha.plan_room_assignments(state, ha.ActionLedger())
    assert len(assignments) == 1
    # Only clean, free room >= double is 301 (201 dirty, 202 OOS, 101 too small)
    assert assignments[0][1].room_id == "301"


def test_step_free_requires_floor_one_and_preserves_scarce_room():
    state = ha.HotelState()
    state.hotel_time = dt(14, 0)
    state.rooms = {
        "101": ha.Room("101", room_type="single", floor=1, step_free=True, clean_status="clean"),
        "201": ha.Room("201", room_type="single", floor=2, step_free=True, clean_status="clean"),  # NOT floor 1!
        "202": ha.Room("202", room_type="double", floor=2, step_free=False, clean_status="clean"),
    }
    state.bookings = {
        "B_flex": ha.Booking("B_flex", status="arriving", room_type="single", party_size=1, needs_room=True, comments="quiet please"),
        "B_wc": ha.Booking("B_wc", status="arriving", room_type="single", party_size=1, needs_room=True, comments="Guest uses a wheelchair, no stairs"),
    }
    assignments = dict((b.booking_id, r.room_id) for b, r, _ in ha.plan_room_assignments(state, ha.ActionLedger()))
    assert assignments["B_wc"] == "101"
    assert assignments["B_flex"] == "201"


def test_preserves_step_free_for_upcoming_arrival():
    state = ha.HotelState()
    state.hotel_time = dt(12, 0)
    state.rooms = {
        "101": ha.Room("101", room_type="double", floor=1, step_free=True, clean_status="clean"),
        "201": ha.Room("201", room_type="double", floor=2, step_free=False, clean_status="clean"),
    }
    state.bookings = {
        "B_now": ha.Booking("B_now", status="arriving", room_type="double", party_size=2, needs_room=True),
        "B_later": ha.Booking("B_later", status="confirmed", room_type="double", party_size=2, step_free=True, needs_room=False),
    }
    assignments = ha.plan_room_assignments(state, ha.ActionLedger())
    assert len(assignments) == 1
    assert assignments[0][0].booking_id == "B_now"
    assert assignments[0][1].room_id == "201"  # Preserves floor-1 step_free room 101 for B_later!


def test_avoids_moves_duplicates_and_respects_negated_comment():
    state = ha.HotelState()
    state.hotel_time = dt(13, 0)
    state.rooms = {
        "101": ha.Room("101", room_type="single", floor=1, step_free=True, clean_status="clean", occupied_by="B_assigned"),
        "201": ha.Room("201", room_type="single", floor=2, step_free=False, clean_status="clean"),
    }
    state.bookings = {
        "B_assigned": ha.Booking("B_assigned", status="checked_in", room_type="single", room_id="101"),
        "B_neg": ha.Booking("B_neg", status="arriving", room_type="single", needs_room=True, comments="No need for step-free access"),
    }
    req = ha.parse_booking_requirements(state.bookings["B_neg"])
    assert req.step_free_required is False

    assignments = ha.plan_room_assignments(state, ha.ActionLedger())
    assert len(assignments) == 1
    assert assignments[0][0].booking_id == "B_neg"
    assert assignments[0][1].room_id == "201"


# ---------------------------------------------------------------------------
# 2. Stale Booking Reports & Event-Driven State + Pagination
# ---------------------------------------------------------------------------

def test_stale_hourly_booking_report_does_not_override_events():
    state = ha.HotelState()
    state.apply_status({"hotel_time": "2026-06-01T10:00:00Z", "status": "running"})
    state.apply_rooms_snapshot([
        {"room_id": "101", "room_type": "single", "floor": 1, "step_free": True, "status": "occupied", "clean_status": "clean", "booking_id": "B_out"},
        {"room_id": "201", "room_type": "double", "floor": 2, "step_free": False, "status": "vacant", "clean_status": "clean"},
    ])
    # Initial hourly report at 10:00
    state.apply_bookings_report({
        "generated_at": "2026-06-01T10:00:00Z",
        "bookings": [
            {"booking_id": "B_cancel", "status": "confirmed", "room_type": "single"},
            {"booking_id": "B_change", "status": "confirmed", "room_type": "single", "step_free": False},
            {"booking_id": "B_out", "status": "checked_in", "room_type": "single", "room_id": "101"},
        ],
    })

    # Events arrive immediately between hourly snapshots
    assert state.apply_event({"id": "e1", "type": "booking_created", "hotel_time": "2026-06-01T10:10:00Z", "booking_id": "B_new", "status": "arriving", "room_type": "double"}) is True
    assert state.apply_event({"id": "e2", "type": "booking_cancelled", "hotel_time": "2026-06-01T10:15:00Z", "booking_id": "B_cancel"}) is True
    assert state.apply_event({"id": "e3", "type": "booking_updated", "hotel_time": "2026-06-01T10:20:00Z", "booking_id": "B_change", "room_type": "family", "step_free": True, "comments": "wheelchair"}) is True
    assert state.apply_event({"id": "e4", "type": "guest_checkout", "hotel_time": "2026-06-01T10:25:00Z", "booking_id": "B_out", "room_id": "101"}) is True
    # Duplicate event ignored
    assert state.apply_event({"id": "e4", "type": "guest_checkout", "hotel_time": "2026-06-01T10:25:00Z", "booking_id": "B_out", "room_id": "101"}) is False

    # Stale hourly report repeats old 10:00 data
    state.apply_bookings_report({
        "generated_at": "2026-06-01T10:00:00Z",
        "bookings": [
            {"booking_id": "B_cancel", "status": "confirmed", "room_type": "single"},
            {"booking_id": "B_change", "status": "confirmed", "room_type": "single", "step_free": False},
            {"booking_id": "B_out", "status": "checked_in", "room_type": "single", "room_id": "101"},
        ],
    })

    assert "B_new" in state.bookings
    assert state.bookings["B_new"].needs_room is True
    assert state.bookings["B_cancel"].cancelled is True
    assert state.bookings["B_change"].room_type == "family"
    assert state.bookings["B_change"].step_free is True
    assert state.bookings["B_out"].status == "checked_out"
    assert state.rooms["101"].status == "vacant"
    assert state.rooms["101"].clean_status == "dirty"
    assert state.rooms["101"].checkout_time == dt(10, 25)


def test_events_pagination_follows_cursor_and_stops_safely():
    session = MagicMock()
    session.get.side_effect = [
        make_fake_response(200, {"events": [{"id": "e1", "type": "notice", "title": "A"}], "next_cursor": "c1", "has_more": True}),
        make_fake_response(200, {"events": [{"id": "e2", "type": "notice", "title": "B"}], "next_cursor": "c2", "has_more": False}),
    ]
    limiter = ha.RateLimiter(max_per_second=4.0, sleep_fn=lambda _: None, clock_fn=lambda: 0.0)
    client = ha.HotelAPIClient(api_key="secret-test-key", session=session, rate_limiter=limiter, sleep_fn=lambda _: None)

    events, cursor = client.fetch_events_paginated(after="c0")
    assert [e["id"] for e in events] == ["e1", "e2"]
    assert cursor == "c2"
    assert session.get.call_args_list[0].kwargs["params"] == {"after": "c0"}
    assert session.get.call_args_list[1].kwargs["params"] == {"after": "c1"}
    # Ensure Authorization header sent on every request
    for call in session.get.call_args_list:
        assert call.kwargs["headers"]["Authorization"] == "Bearer secret-test-key"


# ---------------------------------------------------------------------------
# 3. Cleaning Capacity, Occupied Guard & Hotel Time SLA
# ---------------------------------------------------------------------------

def test_cleaning_respects_capacity_two_never_cleans_occupied_and_uses_hotel_time():
    state = ha.HotelState()
    state.hotel_time = dt(12, 0)
    state.rooms = {
        "101": ha.Room("101", status="occupied", clean_status="dirty", checkout_time=dt(9, 0)),  # Occupied -> NEVER clean!
        "102": ha.Room("102", status="vacant", clean_status="dirty", checkout_time=dt(11, 0)),
        "103": ha.Room("103", status="vacant", clean_status="dirty", checkout_time=dt(9, 30)),  # Earliest deadline!
        "104": ha.Room("104", status="vacant", clean_status="dirty", checkout_time=dt(10, 0)),
        "105": ha.Room("105", status="vacant", clean_status="dirty", checkout_time=dt(10, 30)),
    }
    ledger = ha.ActionLedger()
    first_wave = ha.plan_cleanings(state, ledger)
    assert [r.room_id for r, _, _ in first_wave] == ["103", "104"]
    assert "101" not in [r.room_id for r, _, _ in first_wave]

    # Mark those 2 started at 12:00
    for rm, dl, _ in first_wave:
        state.active_cleanings[rm.room_id] = ha.ActiveJob(
            job_id=f"clean:{rm.room_id}", room_id=rm.room_id, job_type="cleaning",
            started_at=dt(12, 0), expected_duration_min=30.0, deadline=dl,
        )
        rm.clean_status = "cleaning"

    # At 12:20 (only 20 hotel min elapsed), 0 slots available
    state.hotel_time = dt(12, 20)
    state.reconcile_jobs()
    assert ha.plan_cleanings(state, ledger) == []

    # At 12:30 (30 hotel min elapsed), slots free up for next 2 rooms
    state.hotel_time = dt(12, 30)
    state.reconcile_jobs()
    second_wave = ha.plan_cleanings(state, ledger)
    assert [r.room_id for r, _, _ in second_wave] == ["105", "102"]


# ---------------------------------------------------------------------------
# 4. Repair Capacity & Completion Event Tracking
# ---------------------------------------------------------------------------

def test_repair_single_capacity_priority_and_completion_tracking():
    state = ha.HotelState()
    state.hotel_time = dt(10, 0)
    state.repairs = {
        "R1": ha.RepairIssue("R1", "201", description="TV remote broken", reported_at=dt(9, 40)),
        "R2": ha.RepairIssue("R2", "202", description="Sparking outlet", reported_at=dt(9, 55), urgent=True),
        "R3": ha.RepairIssue("R3", "203", description="Leaking sink", reported_at=dt(9, 50)),
    }
    ledger = ha.ActionLedger()

    wave1 = ha.plan_repairs(state, ledger)
    assert len(wave1) == 1
    assert wave1[0][0].issue_id == "R2"  # Urgent/safety first!

    # Dispatch R2 -> occupies the single repair person slot
    state.repairs["R2"].status = "in_progress"
    state.active_repairs["R2"] = ha.ActiveJob(
        job_id="R2", room_id="202", job_type="repair",
        started_at=dt(10, 0), expected_duration_min=45.0, awaiting_completion_event=True,
    )
    # Even at 10:45, without completion event, slot stays busy to prevent duplicate/overlap
    state.hotel_time = dt(10, 45)
    state.reconcile_jobs()
    assert ha.plan_repairs(state, ledger) == []

    # Completion event arrives -> R2 completes and next earliest deadline (R1) is dispatched
    state.apply_event({"id": "ev-rep-done", "type": "repair_completed", "issue_id": "R2", "room_id": "202", "hotel_time": "2026-06-01T10:45:00Z"})
    wave2 = ha.plan_repairs(state, ledger)
    assert len(wave2) == 1
    assert wave2[0][0].issue_id == "R1"


# ---------------------------------------------------------------------------
# 5. Message Topics, Escalation Rules, Safety Priority & No Hallucinations
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "text,expected_topics,expected_escalate",
    [
        ("The AC is broken and the shower is leaking.", ["room_problem"], False),
        ("Loud music from the neighbours, can't sleep.", ["noise"], False),
        ("Our flight is delayed so we will be arriving late tonight.", ["late_arrival"], False),
        ("Can we get an early check-in and drop bags early?", ["early_checkin", "question"], False),
        ("I left my phone charger behind in the room.", ["lost_property"], False),
        ("What time is breakfast tomorrow?", ["question"], False),
        ("There is smoke coming from the bathroom outlet and I want a refund!", ["room_problem", "refund", "safety"], True),
        ("Please reimburse me for last night, I want a refund.", ["refund"], True),
        ("I smell gas in the hallway!", ["safety"], True),
    ],
)
def test_message_topics_and_escalation(text, expected_topics, expected_escalate):
    topics = ha.classify_message_topics(text)
    assert set(expected_topics).issubset(set(topics))
    assert set(topics).issubset(set(ha.VALID_TOPICS))
    assert ha.should_escalate_message(topics) is expected_escalate

    msg = ha.GuestMessage("M1", body=text, received_at=dt(10, 0))
    reply = ha.draft_message_reply(msg, topics, expected_escalate)
    low = reply.lower()
    # Never promise a refund or invent common hotel facts
    assert "we will refund" not in low
    assert "refund approved" not in low
    assert "full refund" not in low
    assert "wifi password" not in low
    assert "check-in is at" not in low
    if "refund" in topics:
        assert "cannot confirm or promise a refund" in low


def test_safety_message_gets_priority_and_30_min_deadline():
    state = ha.HotelState()
    state.hotel_time = dt(10, 0)
    state.messages = {
        "M_normal": ha.GuestMessage("M_normal", body="What time is breakfast?", received_at=dt(9, 30)),
        "M_safety": ha.GuestMessage("M_safety", body="Smoke alarm is ringing!", received_at=dt(9, 55)),
    }
    plans = ha.plan_message_replies(state, ha.ActionLedger())
    assert [p[0].message_id for p in plans] == ["M_safety", "M_normal"]
    assert plans[0][2] is True  # escalate
    assert plans[0][4] == dt(10, 25)  # 30 hotel minutes after 09:55
    assert plans[1][2] is False  # no escalate
    assert plans[1][4] == dt(11, 30)  # 120 hotel minutes after 09:30


# ---------------------------------------------------------------------------
# 6. Ambiguous POST Outcomes, Reconciliation, Rate Limit & Redaction
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "effect",
    [
        requests.ReadTimeout("timed out"),
        requests.ConnectionError("connection reset"),
        make_fake_response(503, text="service unavailable"),
        make_fake_response(409, text="conflict"),
        make_fake_response(200, text="{truncated json"),
    ],
)
def test_post_classifies_ambiguous_outcomes_and_never_auto_retries(effect):
    session = MagicMock()
    if isinstance(effect, Exception):
        session.post.side_effect = effect
    else:
        session.post.return_value = effect

    limiter = ha.RateLimiter(max_per_second=4.0, sleep_fn=lambda _: None, clock_fn=lambda: 0.0)
    client = ha.HotelAPIClient(api_key="super-secret-token", session=session, rate_limiter=limiter)
    res = client.assign_room("B1", "101")
    assert res.outcome == ha.PostOutcome.AMBIGUOUS
    assert session.post.call_count == 1


def test_agent_does_not_repeat_ambiguous_post_and_reconciles_from_events():
    attempts = {"count": 0}

    def post_fn(action, *args):
        if action == "assign_room":
            attempts["count"] += 1
            return ha.PostResult(ha.PostOutcome.AMBIGUOUS, error="ReadTimeout")
        return ha.PostResult(ha.PostOutcome.SUCCEEDED, 200, {"ok": True})

    rooms = [{"room_id": "101", "room_type": "single", "floor": 1, "step_free": False, "status": "vacant", "clean_status": "clean"}]
    bookings = [{"booking_id": "B1", "status": "arriving", "room_type": "single"}]
    client = make_mock_client(
        status_seq=[
            {"hotel_time": "2026-06-01T14:00:00Z", "status": "running"},
            {"hotel_time": "2026-06-01T14:01:00Z", "status": "running"},
            {"hotel_time": "2026-06-01T14:02:00Z", "status": "running"},
        ],
        rooms_seq=[rooms, rooms, rooms],
        bookings_seq=[bookings, bookings, bookings],
        events_seq=[
            ([], None),
            ([], None),
            ([{"id": "e-assigned", "type": "room_assigned", "booking_id": "B1", "room_id": "101", "hotel_time": "2026-06-01T14:01:30Z"}], "e-assigned"),
        ],
        post_fn=post_fn,
    )

    agent = ha.HotelAgent(client=client, sleep_fn=lambda _: None)
    agent.poll_once()  # Sends 1 POST -> ambiguous
    agent.poll_once()  # Must NOT re-POST!
    assert attempts["count"] == 1
    assert len(agent.ledger.ambiguous_records()) == 1

    agent.poll_once()  # Event confirms assignment -> reconciled to succeeded
    assert attempts["count"] == 1
    assert len(agent.ledger.ambiguous_records()) == 0
    assert agent.ledger.records["assign:B1:101"].status == "succeeded"


def test_rate_limiter_enforces_below_five_rps():
    with pytest.raises(ValueError):
        ha.RateLimiter(max_per_second=5.0)

    now = [0.0]
    sleeps = []

    def clock():
        return now[0]

    def sleep(dt_s):
        sleeps.append(dt_s)
        now[0] += dt_s

    limiter = ha.RateLimiter(max_per_second=4.0, sleep_fn=sleep, clock_fn=clock)
    limiter.acquire()
    limiter.acquire()
    limiter.acquire()
    assert sleeps == [pytest.approx(0.25), pytest.approx(0.25)]


def test_secret_redaction_filter_strips_key_and_bearer():
    filt = ha.SecretRedactingFilter(secret="my-ultra-secret-key")
    rec = logging.LogRecord("test", logging.ERROR, "", 1, "Auth failed with my-ultra-secret-key and Bearer othertoken123", (), None)
    filt.filter(rec)
    rendered = rec.getMessage()
    assert "my-ultra-secret-key" not in rendered
    assert "othertoken123" not in rendered
    assert "[REDACTED]" in rendered


# ---------------------------------------------------------------------------
# 7. Notices, Day End & Human Intervention
# ---------------------------------------------------------------------------

def test_notice_action_only_runs_when_explicit_and_supported():
    unclear = ha.Notice(notice_id="N1", title="Check lobby", body="Please review VIP guest", deadline=dt(15, 0), action_payload={"type": "assign_room", "booking_id": "B1", "room_id": "101"})
    assert ha.evaluate_notice_action(unclear) is None  # auto_execute not explicitly set

    unsupported = ha.Notice(notice_id="N2", title="Call taxi", body="Book taxi", action_payload={"type": "book_taxi", "auto_execute": True})
    assert ha.evaluate_notice_action(unsupported) is None

    explicit = ha.Notice(notice_id="N3", title="Clean room", body="VIP arriving", action_payload={"type": "clean_room", "room_id": "101", "auto_execute": True})
    assert ha.evaluate_notice_action(explicit) == {"type": "clean_room", "room_id": "101", "reason": "notice"}


def test_manual_approval_and_day_end_stop():
    client = make_mock_client(
        status_seq=[
            {"hotel_time": "2026-06-01T14:00:00Z", "status": "running"},
            {"hotel_time": "2026-06-01T23:00:00Z", "status": "ended"},
        ],
        rooms_seq=[[{"room_id": "101", "room_type": "single", "floor": 1, "status": "vacant", "clean_status": "clean"}]],
        bookings_seq=[[{"booking_id": "B1", "status": "arriving", "room_type": "single"}]],
    )
    agent = ha.HotelAgent(client=client, manual_approval=True, sleep_fn=lambda _: None)
    agent.poll_once()
    assert client.assign_room.call_count == 0
    assert len(agent.pending_approvals) == 1

    aid = next(iter(agent.pending_approvals))
    agent.enqueue_command(f"approve {aid}")
    agent.poll_once()  # Processes approve + stops on day status=ended
    assert client.assign_room.call_count == 1
    assert agent.stop_requested is True
