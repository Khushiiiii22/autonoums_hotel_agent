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
        client.schedule_cleaning.side_effect = lambda r: ha.PostResult(ha.PostOutcome.SUCCEEDED, 200, {"ok": True})
        client.dispatch_repair.side_effect = lambda r: ha.PostResult(ha.PostOutcome.SUCCEEDED, 200, {"ok": True})
        client.reply_message.side_effect = lambda m, t, tp, e: ha.PostResult(ha.PostOutcome.SUCCEEDED, 200, {"ok": True})
    else:
        client.assign_room.side_effect = lambda b, r: post_fn("assign_room", b, r)
        client.schedule_cleaning.side_effect = lambda r: post_fn("clean_room", r)
        client.dispatch_repair.side_effect = lambda r: post_fn("dispatch_repair", r)
        client.reply_message.side_effect = lambda m, t, tp, e: post_fn("reply_message", m, t, tp, e)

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
    unclear = ha.Notice(notice_id="N1", title="Check lobby", body="Please review VIP guest", deadline=dt(15, 0), action_payload={"type": "assign_room", "booking_id": "B1", "room": 101})
    assert ha.evaluate_notice_action(unclear) is None  # auto_execute not explicitly set

    unsupported = ha.Notice(notice_id="N2", title="Call taxi", body="Book taxi", action_payload={"type": "book_taxi", "auto_execute": True})
    assert ha.evaluate_notice_action(unsupported) is None

    explicit = ha.Notice(notice_id="N3", title="Clean room", body="VIP arriving", action_payload={"type": "clean_room", "room": 101, "auto_execute": True})
    assert ha.evaluate_notice_action(explicit) == {"type": "clean_room", "room_id": "101"}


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


# ---------------------------------------------------------------------------
# 8. Exact API Routes, Payloads, Initial after=0 & Coupled Fixes
# ---------------------------------------------------------------------------

def test_exact_post_routes_and_payload_schemas():
    session = MagicMock()
    session.post.return_value = make_fake_response(200, {"ok": True})
    limiter = ha.RateLimiter(max_per_second=4.0, sleep_fn=lambda _: None, clock_fn=lambda: 0.0)
    client = ha.HotelAPIClient(api_key="test-key", session=session, rate_limiter=limiter)
    base = "https://ai-interview.azzurrohotels.com/api/hotel/v1"

    assert client.assign_room("BK-42", "304").outcome == ha.PostOutcome.SUCCEEDED
    assert client.schedule_cleaning("304").outcome == ha.PostOutcome.SUCCEEDED
    assert client.dispatch_repair(304).outcome == ha.PostOutcome.SUCCEEDED
    assert client.reply_message("MSG-7", "We received your note.", ["question"], False).outcome == ha.PostOutcome.SUCCEEDED

    calls = session.post.call_args_list
    assert len(calls) == 4

    assert calls[0].args[0] == f"{base}/assign"
    assert calls[0].kwargs["json"] == {"booking_id": "BK-42", "room": 304}
    assert type(calls[0].kwargs["json"]["room"]) is int

    assert calls[1].args[0] == f"{base}/clean"
    assert calls[1].kwargs["json"] == {"room": 304}
    assert type(calls[1].kwargs["json"]["room"]) is int

    assert calls[2].args[0] == f"{base}/repair"
    assert calls[2].kwargs["json"] == {"room": 304}
    assert type(calls[2].kwargs["json"]["room"]) is int

    assert calls[3].args[0] == f"{base}/reply"
    assert calls[3].kwargs["json"] == {
        "message_id": "MSG-7",
        "text": "We received your note.",
        "topics": ["question"],
        "escalate": False,
    }
    assert "body" not in calls[3].kwargs["json"]


def test_initial_events_poll_sends_after_zero_and_handles_zero_cursor():
    session = MagicMock()
    session.get.side_effect = [
        make_fake_response(200, {"events": [], "next_cursor": 0, "has_more": False}),
    ]
    limiter = ha.RateLimiter(max_per_second=4.0, sleep_fn=lambda _: None, clock_fn=lambda: 0.0)
    client = ha.HotelAPIClient(api_key="test-key", session=session, rate_limiter=limiter)

    events, cursor = client.fetch_events_paginated()
    assert events == []
    assert cursor == "0"
    assert session.get.call_args.args[0] == "https://ai-interview.azzurrohotels.com/api/hotel/v1/events"
    assert session.get.call_args.kwargs["params"] == {"after": "0"}

    state = ha.HotelState()
    assert state.event_cursor == "0"


def test_reconcile_ambiguous_assign_matches_int_room_and_str_room_id():
    agent = ha.HotelAgent(client=make_mock_client(), sleep_fn=lambda _: None)
    key = "assign:B1:304"
    agent.ledger.mark_pending(key, "assign_room", "B1", {"booking_id": "B1", "room": 304}, dt(14, 0))
    agent.ledger.record_result(key, ha.PostResult(ha.PostOutcome.AMBIGUOUS, error="ReadTimeout"))
    agent.state.bookings["B1"] = ha.Booking("B1", status="arriving", room_type="double", room_id="304")

    agent.reconcile_ambiguous_actions()
    assert agent.ledger.records[key].status == "succeeded"


def test_notice_action_records_in_ledger_without_keyerror():
    client = make_mock_client(
        status_seq=[{"hotel_time": "2026-06-01T14:00:00Z", "status": "running"}],
        rooms_seq=[[{"room": 304, "room_type": "double", "floor": 3, "status": "vacant", "clean_status": "dirty"}]],
        events_seq=[
            (
                [{
                    "id": "e-notice",
                    "type": "notice",
                    "notice_id": "N10",
                    "title": "Clean VIP room",
                    "body": "Prepare room 304",
                    "deadline": "2026-06-01T15:00:00Z",
                    "action": {"type": "clean_room", "room": 304, "auto_execute": True},
                }],
                "e-notice",
            )
        ],
    )
    agent = ha.HotelAgent(client=client, sleep_fn=lambda _: None)
    agent.poll_once()

    assert client.schedule_cleaning.call_count >= 1
    assert agent.state.notices["N10"].action_executed is True
    assert agent.ledger.records["notice:N10:clean_room"].status == "succeeded"


def test_cancelled_booking_aborted_right_before_assign_post():
    client = make_mock_client()
    agent = ha.HotelAgent(client=client, sleep_fn=lambda _: None)
    room = ha.Room("304", room_type="double", floor=3, clean_status="clean")
    booking = ha.Booking("B_cancel", status="cancelled", cancelled=True, room_type="double")

    agent._do_assign_room("assign:B_cancel:304", booking, room, "test")
    assert client.assign_room.call_count == 0


def test_room_and_booking_parsers_accept_room_field():
    state = ha.HotelState()
    state.apply_rooms_snapshot([
        {"room": 304, "room_type": "double", "floor": 3, "step_free": False, "status": "vacant", "clean_status": "clean"}
    ])
    state.apply_bookings_report([
        {"booking_id": "B9", "status": "checked_in", "room_type": "double", "room": 304}
    ])
    assert "304" in state.rooms
    assert state.bookings["B9"].room_id == "304"
    assert state.is_room_occupied("304") is True


# ---------------------------------------------------------------------------
# 9. Regression Tests for Issues 1–9
# ---------------------------------------------------------------------------

def test_arriving_guest_deadline_prioritization_and_walk_away():
    state = ha.HotelState()
    state.hotel_time = dt(14, 25)
    state.rooms = {
        "201": ha.Room("201", room_type="double", floor=2, clean_status="clean"),
    }
    state.bookings = {
        # Arrived at 14:00 -> deadline 14:30 (only 5 hotel min left -> URGENT!)
        "B_urgent": ha.Booking(
            "B_urgent", status="arriving", room_type="single", arrival_time=dt(14, 0),
            wait_deadline=dt(14, 30), needs_room=True,
        ),
        # Arrived at 14:24 -> deadline 14:54 (plenty of time, even though larger room!)
        "B_fresh_double": ha.Booking(
            "B_fresh_double", status="arriving", room_type="double", arrival_time=dt(14, 24),
            wait_deadline=dt(14, 54), needs_room=True,
        ),
    }
    assignments = ha.plan_room_assignments(state, ha.ActionLedger())
    assert len(assignments) == 1
    assert assignments[0][0].booking_id == "B_urgent"
    assert assignments[0][1].room_id == "201"

    # Past 30 hotel min -> marked walked_away and never assigned
    state.hotel_time = dt(14, 31)
    state.reconcile_arrivals()
    assert state.bookings["B_urgent"].walked_away is True
    assert state.bookings["B_urgent"].needs_room is False
    assignments_after = ha.plan_room_assignments(state, ha.ActionLedger())
    assert [b.booking_id for b, _, _ in assignments_after] == ["B_fresh_double"]


def test_stale_rooms_snapshot_cannot_overwrite_event_driven_states():
    state = ha.HotelState()
    state.apply_status({"hotel_time": "2026-06-01T10:00:00Z", "status": "running"})
    state.apply_rooms_snapshot([
        {"room": 101, "room_type": "single", "floor": 1, "status": "occupied", "clean_status": "clean", "booking_id": "B1"},
        {"room": 102, "room_type": "single", "floor": 1, "status": "vacant", "clean_status": "clean"},
        {"room": 103, "room_type": "double", "floor": 1, "status": "vacant", "clean_status": "clean"},
        {"room": 104, "room_type": "double", "floor": 1, "status": "vacant", "clean_status": "clean"},
    ])
    state.apply_event({"id": "e1", "type": "guest_checkout", "hotel_time": "2026-06-01T10:05:00Z", "booking_id": "B1", "room": 101})
    state.apply_event({"id": "e2", "type": "cleaning_started", "hotel_time": "2026-06-01T10:06:00Z", "room": 102})
    state.apply_event({"id": "e3", "type": "room_out_of_service", "hotel_time": "2026-06-01T10:07:00Z", "room": 103})
    state.apply_event({"id": "e4", "type": "checkin", "hotel_time": "2026-06-01T10:08:00Z", "booking_id": "B4", "room": 104})

    # Stale snapshot (older timestamp) tries to reset all 4 rooms to vacant/clean
    state.apply_rooms_snapshot({
        "generated_at": "2026-06-01T10:00:00Z",
        "rooms": [
            {"room": 101, "room_type": "single", "floor": 1, "status": "vacant", "clean_status": "clean"},
            {"room": 102, "room_type": "single", "floor": 1, "status": "vacant", "clean_status": "clean"},
            {"room": 103, "room_type": "double", "floor": 1, "status": "vacant", "clean_status": "clean"},
            {"room": 104, "room_type": "double", "floor": 1, "status": "vacant", "clean_status": "clean"},
        ],
    })
    assert state.rooms["101"].clean_status == "dirty"
    assert state.rooms["102"].clean_status == "cleaning"
    assert "102" in state.active_cleanings
    assert state.rooms["103"].out_of_service is True
    assert state.rooms["103"].status == "out_of_service"
    assert state.rooms["104"].status == "occupied"

    # Strictly newer snapshot confirming clean DOES update room 102
    state.apply_rooms_snapshot({
        "generated_at": "2026-06-01T10:40:00Z",
        "rooms": [{"room": 102, "room_type": "single", "floor": 1, "status": "vacant", "clean_status": "clean"}],
    })
    assert state.rooms["102"].clean_status == "clean"
    assert "102" not in state.active_cleanings


def test_discover_repairs_from_rooms_snapshot_and_room_only_completion():
    state = ha.HotelState()
    state.apply_status({"hotel_time": "2026-06-01T10:00:00Z", "status": "running"})
    snap = {
        "generated_at": "2026-06-01T10:00:00Z",
        "rooms": [
            {"room": 304, "room_type": "double", "floor": 3, "status": "maintenance", "repair_reason": "Broken shower"},
        ],
    }
    state.apply_rooms_snapshot(snap)
    state.apply_rooms_snapshot(snap)  # Must NOT duplicate!
    assert len(state.repairs) == 1
    issue = next(iter(state.repairs.values()))
    assert issue.room_id == "304"
    assert issue.status == "open"

    # Dispatch marks repair active
    issue.status = "in_progress"
    state.active_repairs[issue.issue_id] = ha.ActiveJob(
        job_id=issue.issue_id, room_id="304", job_type="repair",
        started_at=dt(10, 5), expected_duration_min=45.0, awaiting_completion_event=True,
    )

    # Completion event with ONLY room number (no issue_id) releases repair capacity & clears OOS
    state.apply_event({"id": "e-rep", "type": "room_repaired", "room": 304, "hotel_time": "2026-06-01T10:50:00Z"})
    assert state.active_repairs == {}
    assert issue.status == "completed"
    assert state.rooms["304"].out_of_service is False
    assert state.rooms["304"].status == "vacant"


def test_cleaning_start_by_210_vs_complete_240_and_stable_key():
    state = ha.HotelState()
    state.hotel_time = dt(13, 40)
    state.rooms = {
        "201": ha.Room("201", status="vacant", clean_status="dirty", checkout_time=dt(10, 0)),
    }
    state._begin_dirty_episode(state.rooms["201"], checkout_time=dt(10, 0), force_new=True)
    ledger = ha.ActionLedger()
    plan = ha.plan_cleanings(state, ledger)
    assert len(plan) == 1
    rm, complete_by, reason = plan[0]
    assert complete_by == dt(14, 0)  # 240 min after 10:00
    assert "start_by=2026-06-01 13:30" in reason  # 210 min after 10:00
    assert "complete_by=2026-06-01 14:00" in reason
    assert "OVERDUE_START" in reason

    # Missing initial timestamps still produce a stable episode key across polls
    state2 = ha.HotelState()
    state2.hotel_time = None
    state2.apply_rooms_snapshot([{"room": 305, "status": "vacant", "clean_status": "dirty"}])
    ep1 = state2.rooms["305"].dirty_episode_id
    assert ep1 is not None
    state2.hotel_time = dt(11, 0)
    state2.apply_rooms_snapshot([{"room": 305, "status": "vacant", "clean_status": "dirty"}])
    assert state2.rooms["305"].dirty_episode_id == ep1

    key = ha._cleaning_action_key("305", None, episode_id=ep1)
    ledger2 = ha.ActionLedger()
    ledger2.mark_pending(key, "clean_room", "305", {"room": 305}, dt(11, 0))
    ledger2.record_result(key, ha.PostResult(ha.PostOutcome.SUCCEEDED, 200))
    assert ha.plan_cleanings(state2, ledger2) == []


@pytest.mark.parametrize(
    "text,must_include,must_exclude,expected_escalate",
    [
        ("There is a gas leak near the stove!", ["safety"], [], True),
        ("Strong smell of gas on floor 2", ["safety"], [], True),
        ("I'm not asking for a refund, just fix the broken AC.", ["room_problem"], ["refund"], False),
        ("Where is the hair dryer?", ["question"], ["room_problem"], False),
        ("I am a light sleeper, could I get an extra towel?", ["question"], ["room_problem"], False),
        ("Do you have a power adapter?", ["question"], ["room_problem"], False),
        ("The room smells great, thank you!", [], ["room_problem"], False),
        ("We are landing at 23:15 tonight.", ["late_arrival"], ["early_checkin"], False),
        ("Will check in at midnight.", ["late_arrival"], ["early_checkin"], False),
        ("Arriving at 9:30 am, can we check in?", ["early_checkin"], ["late_arrival"], False),
    ],
)
def test_refined_message_classification(text, must_include, must_exclude, expected_escalate):
    topics = ha.classify_message_topics(text)
    for t in must_include:
        assert t in topics, f"Expected {t} in {topics} for {text!r}"
    for t in must_exclude:
        assert t not in topics, f"Did not expect {t} in {topics} for {text!r}"
    assert ha.should_escalate_message(topics) is expected_escalate


def test_room_comment_negations_do_not_upgrade_to_family():
    for comment in (
        "No kids, quiet room please",
        "Travelling solo without extra bed",
        "Do not need a family room, adults only",
        "No need for a double room",
    ):
        b = ha.Booking("B_solo", room_type="single", party_size=1, comments=comment)
        req = ha.parse_booking_requirements(b)
        assert req.min_size == "single", f"Unexpected upgrade for {comment!r}: {req}"

    b_pos = ha.Booking("B_fam", room_type="single", party_size=2, comments="Travelling with kids and need a crib")
    assert ha.parse_booking_requirements(b_pos).min_size == "family"


def test_notice_actions_update_internal_hotel_state_and_block_refund_promises():
    client = make_mock_client(
        status_seq=[{"hotel_time": "2026-06-01T14:00:00Z", "status": "running"}],
        rooms_seq=[
            [
                {"room": 301, "room_type": "double", "floor": 3, "status": "vacant", "clean_status": "clean"},
                {"room": 302, "room_type": "double", "floor": 3, "status": "vacant", "clean_status": "dirty"},
                {"room": 303, "room_type": "double", "floor": 3, "status": "vacant", "clean_status": "clean"},
            ]
        ],
        bookings_seq=[[{"booking_id": "B_vip", "status": "arriving", "room_type": "double"}]],
        events_seq=[
            (
                [
                    {"id": "ev-m", "type": "guest_message", "message_id": "M_vip", "text": "Refund please?", "hotel_time": "2026-06-01T14:00:00Z"},
                    {"id": "ev-n1", "type": "notice", "notice_id": "N_assign", "title": "VIP", "body": "Assign", "action": {"type": "assign_room", "booking_id": "B_vip", "room": 301, "auto_execute": True}},
                    {"id": "ev-n2", "type": "notice", "notice_id": "N_clean", "title": "Clean", "body": "Clean", "action": {"type": "clean_room", "room": 302, "auto_execute": True}},
                    {"id": "ev-n3", "type": "notice", "notice_id": "N_rep", "title": "Repair", "body": "Repair", "action": {"type": "dispatch_repair", "room": 303, "issue_id": "I_303", "auto_execute": True}},
                    {"id": "ev-n4", "type": "notice", "notice_id": "N_bad_reply", "title": "Bad", "body": "Bad", "action": {"type": "reply_message", "message_id": "M_vip", "text": "We will refund your stay immediately.", "auto_execute": True}},
                ],
                "ev-n4",
            )
        ],
    )
    agent = ha.HotelAgent(client=client, sleep_fn=lambda _: None)
    agent.poll_once()

    assert agent.state.bookings["B_vip"].room_id == "301"
    assert agent.state.rooms["301"].occupied_by == "B_vip"
    assert agent.state.rooms["302"].clean_status == "cleaning"
    assert "302" in agent.state.active_cleanings
    assert agent.state.repairs["I_303"].status == "in_progress"
    assert "I_303" in agent.state.active_repairs
    # Notice reply promising refund must NOT have been executed
    assert agent.state.notices["N_bad_reply"].action_executed is False


def test_pending_ledger_persisted_immediately_before_post(tmp_path):
    import json

    state_file = tmp_path / "agent_state.json"
    observed = {}

    def post_fn(action, *args):
        if action == "assign_room":
            saved = json.loads(state_file.read_text(encoding="utf-8"))
            observed["status_during_post"] = saved["ledger"]["assign:B1:304"]["status"]
        return ha.PostResult(ha.PostOutcome.AMBIGUOUS, error="SimulatedDrop")

    client = make_mock_client(post_fn=post_fn)
    agent = ha.HotelAgent(client=client, state_file=state_file, sleep_fn=lambda _: None)
    agent.state.hotel_time = dt(14, 0)
    booking = ha.Booking("B1", status="arriving", room_type="double", needs_room=True)
    room = ha.Room("304", room_type="double", floor=3, clean_status="clean")
    agent.state.bookings["B1"] = booking
    agent.state.rooms["304"] = room

    agent._do_assign_room("assign:B1:304", booking, room, "test")
    assert observed["status_during_post"] == "pending"
    saved_after = json.loads(state_file.read_text(encoding="utf-8"))
    assert saved_after["ledger"]["assign:B1:304"]["status"] == "ambiguous"


def test_no_fixed_2026_01_01_fallback_when_hotel_time_missing():
    assert ha.parse_hotel_time("14:30", anchor=None) is None

    client = make_mock_client()
    agent = ha.HotelAgent(client=client, sleep_fn=lambda _: None)
    agent.state.hotel_time = None
    room = ha.Room("304", room_type="double", floor=3, clean_status="dirty")
    agent.state.rooms["304"] = room

    agent._do_clean_room("clean:304:ep1", room, None, "test")
    assert agent.state.active_cleanings["304"].started_at is None

    # When hotel_time arrives later, job is anchored rather than prematurely released!
    agent.state.hotel_time = dt(15, 0)
    agent.state.reconcile_jobs()
    assert "304" in agent.state.active_cleanings
    assert agent.state.active_cleanings["304"].started_at == dt(15, 0)


def test_operator_commands_with_confirmation_and_safety_checks():
    client = make_mock_client()
    agent = ha.HotelAgent(client=client, sleep_fn=lambda _: None)
    agent.state.hotel_time = dt(14, 0)
    agent.state.rooms = {
        "304": ha.Room("304", room_type="double", floor=3, status="vacant", clean_status="clean"),
        "305": ha.Room("305", room_type="single", floor=3, status="occupied", clean_status="dirty"),
        "306": ha.Room("306", room_type="single", floor=3, status="vacant", clean_status="dirty"),
        "307": ha.Room("307", room_type="single", floor=3, status="vacant", clean_status="clean"),
    }
    agent.state.bookings = {
        "B1": ha.Booking("B1", status="arriving", room_type="double", needs_room=True),
        "B_cancel": ha.Booking("B_cancel", status="cancelled", cancelled=True, room_type="single"),
    }
    agent.state.messages = {
        "M1": ha.GuestMessage("M1", body="I want a refund for my broken AC.", received_at=dt(13, 50)),
    }

    # Safety rejects: cancelled booking, occupied clean, refund promise
    agent._handle_command("assign B_cancel 304 confirm")
    agent._handle_command("clean 305 confirm")
    agent._handle_command("reply M1 We will refund you today. --confirm")
    assert client.assign_room.call_count == 0
    assert client.schedule_cleaning.call_count == 0
    assert client.reply_message.call_count == 0

    # Without confirm -> queued for approval
    agent._handle_command("assign B1 304")
    assert client.assign_room.call_count == 0
    aid = next(iter(agent.pending_approvals))
    agent._handle_command(f"approve {aid}")
    assert client.assign_room.call_count == 1
    assert agent.state.bookings["B1"].room_id == "304"

    # Immediate confirm commands work and enforce documented payloads + topic classification from guest msg
    agent._handle_command("clean 306 confirm")
    agent._handle_command("repair 307 confirm")
    agent._handle_command("reply M1 Thank you, management will review this request. --confirm")
    assert client.schedule_cleaning.call_args.args == (306,)
    assert client.dispatch_repair.call_args.args == (307,)
    assert client.reply_message.call_args.args[0] == "M1"
    assert set(client.reply_message.call_args.args[2]) == {"room_problem", "refund"}
    assert client.reply_message.call_args.args[3] is True


def test_cancel_checked_in_booking_frees_room_and_marks_dirty():
    state = ha.HotelState()
    state.apply_status({"hotel_time": "2026-06-01T12:00:00Z", "status": "running"})
    state.apply_rooms_snapshot([
        {"room": 202, "room_type": "double", "floor": 2, "status": "occupied", "clean_status": "clean", "booking_id": "B2"}
    ])
    state.apply_bookings_report([
        {"booking_id": "B2", "status": "checked_in", "room_type": "double", "room": 202}
    ])
    state.apply_event({"id": "e-c", "type": "booking_cancelled", "booking_id": "B2", "hotel_time": "2026-06-01T12:15:00Z"})
    assert state.bookings["B2"].cancelled is True
    assert state.rooms["202"].status == "vacant"
    assert state.rooms["202"].clean_status == "dirty"
    assert state.rooms["202"].occupied_by is None
