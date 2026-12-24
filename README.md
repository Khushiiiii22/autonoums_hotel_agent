# Hotel Management Agent

A Python agent for the Azzurro Hotels interview API (`https://ai-interview.azzurrohotels.com/api/hotel/v1`).

It polls `GET /status`, `GET /rooms`, `GET /bookings`, and paginated `GET /events?after=...`, maintains authoritative event-driven state (so stale hourly booking snapshots never overwrite newer events), and schedules:

- **Room assignments** — free, clean rooms only; respects `single < double < family`, `step_free` on floor 1, and booking comments; prefers the smallest suitable room and preserves scarce rooms for guests with stricter or upcoming needs; avoids unnecessary moves and duplicates.
- **Cleaning** — within **4 hotel hours** of checkout, max **2 cleaners** concurrent, **30 hotel minutes** per room; never cleans an occupied room.
- **Repairs** — within **2 hotel hours**, max **1 repair person** concurrent, **45 hotel minutes** per job; tracks completion events and avoids duplicate dispatches.
- **Guest messages** — replies **once per message** within **2 hotel hours** (or **30 hotel minutes** for `safety`); tags every applicable topic from `room_problem`, `noise`, `late_arrival`, `early_checkin`, `refund`, `lost_property`, `safety`, `question`; sets `escalate=true` **only** for `refund` or `safety`; never promises refunds or invents hotel facts.
- **Notices & human intervention** — displays notices prominently with `hotel_time` deadlines; only executes notice actions when instructions and supported API action metadata are explicit; supports live terminal controls (`pause`, `resume`, `manual`, `auto`, `status`, `notices`, `ack`, `approve`, `reject`, `ambiguous`, `resolve`, `quit`).
- **Safety & reliability** — uses `hotel_time` (not wall-clock time) for all deadlines, enforces strictly **below 5 HTTP requests/sec** (default `4.0 req/s`), redacts `HOTEL_KEY` and `Bearer` tokens from logs, and **never blindly retries ambiguous POSTs** (timeouts, connection errors, `409`, `5xx`, or truncated JSON responses).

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
| `status` | Show `hotel_time`, room counts, cleaner/repair slots, pending approvals, and ambiguous POSTs |
| `pause` / `resume` | Pause or resume automatic POSTs while polling continues |
| `manual` / `auto` | Switch between approval-gated mode and automatic mode |
| `notices` | Reprint all unacknowledged notices and deadlines |
| `ack <notice_id>` | Mark a notice acknowledged locally |
| `approve <id>` / `reject <id>` | Approve or reject a queued action in manual mode |
| `ambiguous` | List POSTs whose outcome was uncertain and are awaiting reconciliation |
| `resolve <action_key> done\|failed` | Manually mark an ambiguous POST resolved after verifying in the hotel UI/API |
| `help` | Print available commands |
| `quit` | Stop the agent cleanly |

## Before Starting a Practice Day

1. **Check the live API route & payload names** in the interview documentation against `APIRoutes` and the `POST` methods in `hotel_agent.py` (this repo was built without calling the live API):
   - `GET /status`, `GET /rooms`, `GET /bookings`, `GET /events?after=...`
   - `POST /bookings/{booking_id}/assign` (`{"booking_id", "room_id"}`)
   - `POST /rooms/{room_id}/clean` (`{"room_id", "reason"}`)
   - `POST /repairs` (`{"room_id", "issue_id", "description"}`)
   - `POST /messages/{message_id}/reply` (`{"body", "topics", "escalate"}`)
   Update `APIRoutes` or payload keys if the API documentation uses different names.
2. **Place your real `HOTEL_KEY` in `.env`** (copied from `.env.example`).
3. **Start the practice day yourself** in the Azzurro portal/API (this agent never starts a practice or final day).
4. **Launch in `--dry-run` or `--manual-approval` first** for a few polls to verify event parsing, room assignments, notices, and replies look right against the live schema.
5. **Switch to normal mode** (`python3 hotel_agent.py` or type `auto`), keep an eye on **NOTICE** banners and any **AMBIGUOUS POST** errors, and use `pause` / `ack` / `resolve` if you need to intervene.
6. The agent stops automatically when the day ends (or on `quit` / `Ctrl+C`). Logs are saved to `logs/hotel_agent.log` with secrets redacted.
