# Hotel Management Agent

A Python agent for the Azzurro Hotels interview API (`https://ai-interview.azzurrohotels.com/api/hotel/v1`).

It polls `GET /status`, `GET /rooms`, `GET /bookings`, and paginated `GET /events?after=...`, maintains authoritative event-driven state (so stale hourly booking snapshots never overwrite newer events), and schedules:

- **Room assignments** — free, clean rooms only; respects `single < double < family`, `step_free` on floor 1, and negated/positive booking comments; prefers the smallest suitable room and preserves scarce rooms for guests with stricter or upcoming needs; tracks the **30-hotel-minute** arrival walk-away deadline and prioritizes urgent guests; avoids unnecessary moves and duplicates.
- **Cleaning** — tracks both the **210-hotel-minute start-by** deadline (3.5 hr) and **240-hotel-minute completion** limit (4 hr) after checkout, max **2 cleaners** concurrent, **30 hotel minutes** per room; uses stable dirty-episode action keys; never cleans an occupied room.
- **Repairs** — within **2 hotel hours**, max **1 repair person** concurrent, **45 hotel minutes** per job; discovers repair-needed rooms from both events and `/rooms` snapshots; handles repair completion events (including room-only completions) and avoids duplicate dispatches.
- **Guest messages** — replies **once per message** within **2 hotel hours** (or **30 hotel minutes** for `safety`); tags every applicable topic from `room_problem`, `noise`, `late_arrival`, `early_checkin`, `refund`, `lost_property`, `safety`, `question` (including `"gas leak"`, `"smell of gas"`, numeric arrival times, and refund-negation filtering); sets `escalate=true` **only** for `refund` or `safety`; blocks refund promises and never invents hotel facts.
- **Notices & human intervention** — displays notices prominently with `hotel_time` deadlines; updates internal `HotelState` after successful explicit notice-triggered actions; supports live terminal controls (`assign`, `clean`, `repair`, `reply`, `pause`, `resume`, `manual`, `auto`, `status`, `notices`, `ack`, `approve`, `reject`, `ambiguous`, `resolve`, `quit`).
- **Safety & reliability** — uses `hotel_time` explicitly (no fixed-date fallbacks or wall-clock deadlines), protects event-driven room state from stale `/rooms` snapshots, enforces strictly **below 5 HTTP requests/sec** (default `4.0 req/s`), redacts `HOTEL_KEY` and `Bearer` tokens from logs, persists `pending` ledger records immediately before every POST, and **never blindly retries ambiguous POSTs**.

## Files

- `hotel_agent.py` — main agent, API client, rate limiter, planners, and CLI
- `tests/test_hotel_agent.py` — automated test suite using mocked API responses
- `requirements.txt` — Python dependencies (`requests`, `python-dotenv`, `pytest`)
- `.env.example` — template environment file (copy to `.env`)
- `.gitignore` — ignores `.env`, `.venv`, logs, runtime state, and caches

## Setup (macOS Terminal)

```bash
cd /Users/khushi22/hotel_agent
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Open `.env` in your local editor (or use `nano .env`) and set your key:

```env
HOTEL_KEY=your-real-key-here
```

Do **not** commit `.env`, print it, or paste your key into chat.

## Run Tests (Mocked, No Live API Calls)

```bash
cd /Users/khushi22/hotel_agent
source .venv/bin/activate
pytest -v
```

## Launch Options

Dry-run first (polls and logs decisions, sends **zero** POST requests):

```bash
python3 hotel_agent.py --dry-run
```

Supervised mode (queues every POST for explicit terminal approval):

```bash
python3 hotel_agent.py --manual-approval
```

Normal automatic mode (with live intervention commands available):

```bash
python3 hotel_agent.py
```

Optional flags:

- `--poll-interval 1.0` — seconds between polls (minimum `0.25`)
- `--max-polls 10` — stop automatically after N poll cycles
- `--log-file logs/hotel_agent.log` — redacted log destination
- `--state-file .state/day.json` — optional cursor & POST ledger persistence across restarts
- `--no-stdin` — disable interactive terminal input

## Live Intervention Commands

While the agent is running, type any command and press Enter:

| Command | Effect |
| --- | --- |
| `status` | Show `hotel_time`, room counts, waiting/walked-away arrivals, cleaner/repair slots, pending approvals, and ambiguous POSTs |
| `pause` / `resume` | Pause or resume automatic POSTs while polling continues |
| `manual` / `auto` | Switch between approval-gated mode and automatic mode |
| `notices` | Reprint all unacknowledged notices and deadlines |
| `ack <notice_id>` | Mark a notice acknowledged locally |
| `assign <booking_id> <room> [confirm]` | Queue (or confirm) a manual `POST /assign` after eligibility and cancellation checks |
| `clean <room> [confirm]` | Queue (or confirm) a manual `POST /clean` after occupancy, capacity, and dedupe checks |
| `repair <room> [confirm]` | Queue (or confirm) a manual `POST /repair` after capacity and dedupe checks |
| `reply <message_id> <text> [--confirm]` | Queue (or confirm) a manual `POST /reply`; classifies topics from the guest message and blocks refund promises |
| `approve <id>` / `reject <id>` | Approve or reject a queued action in manual mode |
| `ambiguous` | List POSTs whose outcome was uncertain and are awaiting reconciliation |
| `resolve <action_key> done\|failed` | Manually mark an ambiguous POST resolved after verifying in the hotel UI/API |
| `help` | Print available commands |
| `quit` | Stop the agent cleanly |

## API Endpoints Used

Base URL: `https://ai-interview.azzurrohotels.com/api/hotel/v1`

- `GET /status`
- `GET /rooms`
- `GET /bookings`
- `GET /events?after=0` (follows pagination cursor on subsequent polls)
- `POST /assign` — `{"booking_id": "...", "room": 304}`
- `POST /clean` — `{"room": 304}`
- `POST /repair` — `{"room": 304}`
- `POST /reply` — `{"message_id": "...", "text": "...", "topics": [...], "escalate": true/false}`

## Before Starting a Practice Day

1. **Confirm response field names** (e.g., `hotel_time` format, event pagination wrapper, room/booking status names, and notice structure) during your first `--dry-run` poll.
2. **Place your real `HOTEL_KEY` in `.env`** (copied from `.env.example`).
3. **Start the practice day yourself** in the Azzurro portal/API (this agent never starts a practice or final day).
4. **Launch in `--dry-run` or `--manual-approval` first** for a few polls to verify event parsing, room assignments, notices, and replies look right against the live schema.
5. **Switch to normal mode** (`python3 hotel_agent.py` or type `auto`), keep an eye on **NOTICE** banners and any **AMBIGUOUS POST** errors, and use `pause` / `ack` / `resolve` if you need to intervene.
6. The agent stops automatically when the day ends (or on `quit` / `Ctrl+C`). Logs are saved to `logs/hotel_agent.log` with secrets redacted.
