# QueueForge – Distributed Job Processing Platform

A backend-focused distributed background job processing platform built with **FastAPI, Redis (Upstash REST), Lua scripts, Python Workers, and React**.

[![API](https://img.shields.io/badge/API-Live-success)](https://queueforge-distributed-platform.onrender.com/health)
[![Dashboard](https://img.shields.io/badge/Dashboard-Live-blue)](https://queueforge-distributed-platform-1.onrender.com/)
[![Offline Tests](https://img.shields.io/badge/Offline%20Tests-231%20Passed-brightgreen)](#testing)
[![Staging Tests](https://img.shields.io/badge/Live%20Staging%20Tests-14%20Pending-yellow)](#live-staging-suite-pending)

## Live Demo

- **Dashboard:** https://queueforge-distributed-platform-1.onrender.com/
- **API:** https://queueforge-distributed-platform.onrender.com/
- **API Documentation:** https://queueforge-distributed-platform.onrender.com/docs
- **Health Check:** https://queueforge-distributed-platform.onrender.com/health

## Overview

QueueForge demonstrates reliable asynchronous task execution, atomic queue state transitions, and crash-safe background worker coordination using Redis and Lua.

Clients submit jobs through a FastAPI REST API or React dashboard. All job creation, scheduling, claiming, lease renewal, completion, failure handling, and recovery transitions execute atomically inside **seven Redis Lua scripts** anchored to **Redis `TIME`** as the single authoritative clock.

## Key Features

### Job Management & API
- FastAPI REST API with separate liveness (`/health`) and sanitized Redis readiness (`/ready`) endpoints.
- Atomic job enqueueing and scheduling via `POST /jobs` with timezone-aware `scheduled_at` validation.
- Idempotency key support checked atomically **before** time-based `scheduled_at` rejection, with automatic cleanup of stale mappings.
- Lazy Upstash Redis client initialization (`config.create_redis_client()`) so imports never require live credentials or open network connections.
- Status inspection via `GET /jobs/{job_id}`, recent job listing via `GET /jobs`, and status counts via `GET /stats`.

### Worker Reliability & Correctness
- **Atomic Lua state transitions:** All seven critical lifecycle operations run server-side inside Redis Lua scripts.
- **Redis `TIME` clock consistency:** Shared `LUA_TIME_HELPER` reads `redis.call('TIME')` at most once per script execution, eliminating application-server clock skew.
- **Ownership fencing:** Every claim generates a UUID `worker_token`; `COMPLETE_SCRIPT`, `RENEW_LEASE_SCRIPT`, and `FAIL_SCRIPT` reject stale workers without mutating state.
- **Lease-based processing & heartbeats:** Background daemon heartbeat thread renews active leases and detects ownership loss (aborting finalization on timeout or lost ownership).
- **Retries with exponential backoff & jitter:** Configurable attempt limits, delayed retries via sorted sets, immediate retry fallback when optional schedule args are omitted/invalid, and `PermanentJobError` bypass straight to the DLQ.
- **Bounded crash recovery & scheduling promotion:** Expired leases and due scheduled jobs drain in bounded batches per tick to keep worker loops responsive.
- **Dead Letter Queue (DLQ) & attempt history:** Exhausted or permanently failed jobs move to `queueforge:dead` with bounded attempt history (max 20 entries, error messages truncated to 1000 bytes).
- **Duplicate cleanup & graceful shutdown:** Queue cleanup uses `LREM count 0`, and workers handle `SIGINT`/`SIGTERM` cleanly.

### Dashboard
- React 19 + Vite interface for submitting `process_file` jobs, inspecting individual job status by ID, and monitoring status cards and the latest 10 jobs.
- Automatic refresh every 5 seconds.

## Architecture

```mermaid
flowchart TD
    A[Client / React Dashboard] --> B[FastAPI REST API<br/>main.py]
    B -->|CREATE_JOB_SCRIPT| C[(Upstash Redis<br/>Atomic Lua + Redis TIME)]
    D[Python Worker<br/>workers/worker.py] -->|PROMOTE_SCRIPT| C
    D -->|CLAIM_SCRIPT| C
    D -->|RENEW_LEASE_SCRIPT<br/>heartbeat thread| C
    D -->|execute_job| E[Task Execution]
    E -->|Success: COMPLETE_SCRIPT| C
    E -->|Retryable / Permanent Error:<br/>FAIL_SCRIPT| C
    D -->|RECOVER_SCRIPT| C
    C -->|Status & Recent Jobs| B
    B --> A
```

### Job-Processing Workflow

1. A client submits a job (`POST /jobs`) with optional `scheduled_at` and `idempotency_key`.
2. `CREATE_JOB_SCRIPT` checks any existing idempotency mapping first, validates `scheduled_at` against Redis `TIME`, generates `created_at`/`updated_at`, stores the job JSON, and pushes the ID to `queueforge:jobs` (or `queueforge:scheduled` with a 6-decimal epoch score).
3. On each loop tick, the worker runs bounded `PROMOTE_SCRIPT` batches to move due scheduled/retry jobs into `queueforge:jobs` and periodically runs bounded `RECOVER_SCRIPT` batches to requeue or dead-letter expired leases.
4. `CLAIM_SCRIPT` atomically moves a job via `RPOPLPUSH` to `queueforge:processing`, assigns a `worker_token`, increments `attempts`, and records its lease expiry in `queueforge:leases`.
5. While `execute_job()` runs, a background heartbeat thread calls `RENEW_LEASE_SCRIPT` to extend the lease using Redis `TIME`.
6. On completion, `COMPLETE_SCRIPT` verifies `worker_token`, records the result and `completed_at`, clears transient fields, and removes queue/lease entries (`LREM count 0`, `ZREM`).
7. On failure, `FAIL_SCRIPT` verifies `worker_token`, appends to bounded `attempt_history`, and either schedules a delayed retry (exponential backoff + jitter), falls back to immediate retry if scheduling args are omitted/invalid, or moves the job to `queueforge:dead` on `PermanentJobError` or when `attempts >= MAX_ATTEMPTS`.

## Technology Stack

| Component | Technology |
|---|---|
| Backend API | Python 3.11, FastAPI, Pydantic, Uvicorn |
| State & Queue | Redis, Upstash Redis REST (`upstash-redis`), Server-side Lua |
| Background Worker | Python (`threading`, `signal`, `uuid`) |
| Frontend Dashboard | React 19, JavaScript, Vite 8 |
| Offline Testing | Pytest, FastAPI TestClient (`httpx`), `fakeredis[lua]`, `lupa` |
| Deployment | Render (API & static dashboard), Upstash (managed Redis) |
| Version Control | Git, GitHub |

## Redis Data Model & Atomic Lua Scripts

### Keys & Queues (`config.py`)

| Key / Pattern | Type | Purpose |
|---|---|---|
| `queueforge:jobs` | List | Ready jobs waiting to be claimed |
| `queueforge:processing` | List | Jobs currently claimed by workers |
| `queueforge:scheduled` | Sorted Set | Scheduled and delayed-retry jobs scored by 6-decimal UTC epoch |
| `queueforge:leases` | Sorted Set | Active processing leases scored by 6-decimal expiry epoch |
| `queueforge:dead` | List | Dead-letter queue for exhausted or permanently failed jobs |
| `queueforge:job:<job_id>` | String (JSON) | Job metadata, status, timestamps, result/error, and `attempt_history` |
| `queueforge:idempotency:<key>` | String | Maps an idempotency key to its `job_id` |
| `queueforge:idempotency:no-key` | Sentinel Key | Passed when no idempotency key is provided |

### Atomic Lua Scripts

| Script | Module | Responsibility |
|---|---|---|
| `CREATE_JOB_SCRIPT` | `main.py` | Idempotency-first lookup & stale-key cleanup, Redis `TIME` `scheduled_at` validation, atomic job creation, enqueue/schedule write |
| `PROMOTE_SCRIPT` | `workers/worker.py` | Moves due scheduled/retry jobs (`score <= now`) to `queueforge:jobs` in bounded batches and cleans stale entries |
| `CLAIM_SCRIPT` | `workers/worker.py` | Validates finite positive `lease_seconds`, `RPOPLPUSH` claim, cleans missing/non-`queued` IDs, assigns `worker_token` and lease |
| `COMPLETE_SCRIPT` | `workers/worker.py` | Token-fenced completion, stores `result` and `completed_at`, clears lease/error fields, removes queue (`LREM 0`) and lease entries |
| `RENEW_LEASE_SCRIPT` | `workers/worker.py` | Token-fenced lease extension; returns `0` (lost/unavailable), `1` (renewed), or `2` (invalid/non-advancing duration while still owned) |
| `FAIL_SCRIPT` | `workers/worker.py` | Token-fenced failure handling, bounded `attempt_history`, delayed retry via relative delay, immediate fallback, or DLQ routing |
| `RECOVER_SCRIPT` | `workers/worker.py` | Bounded scan of expired leases (`score <= now`), requeues below `MAX_ATTEMPTS`, moves exhausted jobs to DLQ, cleans stale entries |

## Worker Reliability Configuration

Defaults defined in `workers/worker.py`:

| Setting | Default | Description |
|---|---:|---|
| `MAX_ATTEMPTS` | `3` | Maximum attempts before moving a job to `queueforge:dead` |
| `LEASE_SECONDS` | `300` | Initial and renewed lease duration (seconds) |
| `HEARTBEAT_INTERVAL_SECONDS` | `100.0` | `LEASE_SECONDS / 3` renewal interval |
| `HEARTBEAT_JOIN_TIMEOUT_SECONDS` | `5.0` | Join timeout before skipping finalization to preserve ownership safety |
| `PROMOTE_BATCH_SIZE` / `MAX_PROMOTE_BATCHES_PER_TICK` | `50` / `5` | Bounded scheduled-job promotion per tick |
| `RECOVERY_BATCH_SIZE` / `MAX_RECOVERY_BATCHES_PER_TICK` | `50` / `5` | Bounded expired-lease recovery per tick |
| `RECOVERY_INTERVAL_SECONDS` | `10.0` (±`20%` jitter) | Interval between recovery checks |
| `RETRY_BASE_DELAY_SECONDS` / `RETRY_MAX_DELAY_SECONDS` | `5.0` / `300.0` (±`20%` jitter) | Exponential backoff bounds |

### Redis `TIME` Timestamp Consistency

`config.py` defines a shared `LUA_TIME_HELPER` prepended to all seven scripts:
- Calls `redis.call('TIME')` **at most once** per script execution and memoizes the result (skipped entirely on early exits such as idempotency hits or rejected stale tokens).
- Formats all sorted-set time scores to fixed **six-decimal precision** (`string.format('%.6f', ts)`).
- Emits fixed-width **32-character UTC ISO-8601** timestamps (`YYYY-MM-DDTHH:MM:SS.ffffff+00:00`) for `created_at`, `updated_at`, `started_at`, `last_started_at`, `completed_at`, `failed_at`, and `attempt_history[].ended_at`.
- Accepts **relative durations** (`lease_seconds`, `retry_delay`) in Lua rather than Python-generated expiry/retry timestamps, protecting correctness under skewed API or worker clocks.

## API Endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/` | Service metadata |
| `GET` | `/health` | Liveness probe (does not depend on Redis) |
| `GET` | `/ready` | Readiness probe (`PING` Redis; returns sanitized `503` on failure) |
| `POST` | `/jobs` | Create an immediate or scheduled job (optional `idempotency_key`) |
| `GET` | `/jobs/{job_id}` | Fetch stored job document (`404` if not found) |
| `GET` | `/jobs` | Return `total` and the latest 10 jobs sorted descending by `created_at` |
| `GET` | `/stats` | Return counts for `total`, `queued`, `scheduled`, `processing`, `completed`, and `failed` |

### Examples

**Create a job (`POST /jobs`):**

```json
{
  "task_name": "process_file",
  "payload": { "filename": "report.pdf" },
  "scheduled_at": "2026-12-31T12:00:00+00:00",
  "idempotency_key": "req-001"
}
```

`scheduled_at` and `idempotency_key` are optional. Validation responses for `scheduled_at`:
- `422 Unprocessable Entity`: malformed datetime strings rejected by Pydantic.
- `400 Bad Request`: timezone-naive datetime, past `scheduled_at` relative to Redis `TIME` (when no active idempotency hit exists), or Lua-level invalid/non-finite timestamp.

**Example response (`POST /jobs` — scheduled):**

```json
{
  "job_id": "550e8400-e29b-41d4-a716-446655440000",
  "task_name": "process_file",
  "payload": { "filename": "report.pdf" },
  "status": "scheduled",
  "scheduled_at": "2026-12-31T12:00:00+00:00",
  "created_at": "2026-12-31T11:55:00.123456+00:00",
  "updated_at": "2026-12-31T11:55:00.123456+00:00"
}
```

**Health & readiness (`GET /health`, `GET /ready`):**

```json
{ "status": "healthy" }
```

```json
{ "status": "ready" }
```

If Redis is unavailable or credentials are missing, `GET /ready` returns `503`:

```json
{ "detail": "Service unavailable" }
```

**Stats (`GET /stats`):**

```json
{
  "total": 12,
  "queued": 2,
  "scheduled": 1,
  "processing": 1,
  "completed": 7,
  "failed": 1
}
```

**Recent jobs (`GET /jobs`):**

```json
{
  "total": 12,
  "jobs": [
    {
      "job_id": "550e8400-e29b-41d4-a716-446655440000",
      "task_name": "process_file",
      "payload": { "filename": "report.pdf" },
      "status": "queued",
      "created_at": "2026-12-31T11:55:00.123456+00:00",
      "updated_at": "2026-12-31T11:55:00.123456+00:00"
    }
  ]
}
```

## Project Structure

```text
QueueForge/
├── config.py                        # Queue names, key helpers, lazy Redis client, LUA_TIME_HELPER
├── main.py                          # FastAPI application & CREATE_JOB_SCRIPT
├── workers/
│   └── worker.py                    # Worker loop, heartbeat thread, and 6 Lua scripts
├── dashboard/                       # React 19 + Vite 8 dashboard
│   ├── package.json
│   ├── vite.config.js
│   └── src/App.jsx
├── tests/                           # Default offline pytest suite (FakeRedis + Lupa)
│   ├── conftest.py                  # Isolated FakeServer fixture & dummy offline env vars
│   ├── test_config.py               # Config constants & import-time safety (7 tests)
│   ├── test_lua_time_helper.py      # Redis TIME helper formatting & caching (22 tests)
│   ├── test_main.py                 # API endpoints, idempotency, CREATE_JOB_SCRIPT (28 tests)
│   ├── test_redis_init.py           # Lazy client init & credential validation (12 tests)
│   ├── test_worker.py               # execute_job task handler (3 tests)
│   ├── test_worker_concurrency.py   # Multi-worker & race tests (8 tests)
│   ├── test_worker_lifecycle.py     # End-to-end lifecycle, heartbeats, batching (53 tests)
│   └── test_worker_scripts.py       # Worker Lua scripts, fencing, retries, DLQ (98 tests)
├── integration_tests/
│   └── staging_upstash_suite.py     # Opt-in live staging suite (14 tests, outside default pytest)
├── requirements.txt
├── .env.example
└── README.md
```

## Run Locally

### 1. Clone the repository

```bash
git clone https://github.com/Pallavi-vi-1234/QueueForge-Distributed-Platform-v2.git
cd QueueForge-Distributed-Platform-v2
```

### 2. Create and activate a virtual environment

```bash
python -m venv .venv
```

- **Linux / macOS:** `source .venv/bin/activate`
- **Windows:** `.venv\Scripts\activate`

### 3. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure environment variables

Create a `.env` file in the project root with your own Upstash Redis credentials (never commit `.env`):

```env
UPSTASH_REDIS_REST_URL=your_upstash_redis_rest_url
UPSTASH_REDIS_REST_TOKEN=your_upstash_redis_rest_token
```

### 5. Start the FastAPI server

```bash
uvicorn main:app --reload
```

Interactive OpenAPI docs: `http://127.0.0.1:8000/docs`

### 6. Start the background worker

In a separate terminal with `.venv` activated:

```bash
python workers/worker.py
```

### 7. Start the dashboard

In a separate terminal:

```bash
cd dashboard
npm install
npm run dev
```

*Note:* `dashboard/src/App.jsx` sends requests to relative paths (`const API = ""`), and `dashboard/vite.config.js` does not include a built-in dev proxy to port `8000`. For standalone local development, run the frontend behind a proxy or point `API` at your local FastAPI server URL (`main.py` allows CORS from `http://localhost:5173`).

## Testing

### Offline Automated Test Suite

The default test suite runs completely **offline** using isolated in-memory **`fakeredis[lua]` + `lupa`** instances (never connecting to Upstash or production Redis). `tests/conftest.py` sets dummy environment variables (`https://offline-test.invalid` / `offline-test-token`) before importing application modules.

```bash
.venv/bin/python -m pytest -v
```

**Latest verified offline result:**

- **231 passed, 1 warning** (in `5.35s`)
- Warning: pre-existing `StarletteDeprecationWarning` from `fastapi/testclient.py:1` (`Using httpx with starlette.testclient is deprecated; install httpx2 instead.`)

Breakdown by module:

- `tests/test_worker_scripts.py`: 98 passed
- `tests/test_worker_lifecycle.py`: 53 passed
- `tests/test_main.py`: 28 passed
- `tests/test_lua_time_helper.py`: 22 passed
- `tests/test_redis_init.py`: 12 passed
- `tests/test_worker_concurrency.py`: 8 passed
- `tests/test_config.py`: 7 passed
- `tests/test_worker.py`: 3 passed

### Live Staging Suite (Pending)

`integration_tests/staging_upstash_suite.py` contains **14 opt-in staging tests** covering connectivity, `/ready` sanitization, all seven Lua script contracts, Redis `TIME`-generated timestamps, past `scheduled_at` rejection, idempotency-before-past ordering, concurrent heartbeat behavior, and `renew`/`complete` vs. `recover` races.

- **Status:** All 14 tests collect cleanly (`pytest --collect-only -q integration_tests/staging_upstash_suite.py`), are intentionally excluded from default `pytest` collection, and **have not yet been executed against a live Upstash staging database**.
- **Safety gates:** Requires `QUEUEFORGE_STAGING_CONFIRM=yes-staging-only`, dedicated staging env vars (`QUEUEFORGE_STAGING_REDIS_URL`, `QUEUEFORGE_STAGING_REDIS_TOKEN`, `QUEUEFORGE_STAGING_EXPECTED_HOST`), HTTPS/hostname validation, fail-closed collision checks against production URL env vars, unique ephemeral namespaces, and exact-key cleanup only (no `FLUSHDB`, `KEYS`, or `SCAN`).

## Deployment

- **Render:** Hosts the FastAPI API and React static dashboard.
- **Upstash:** Managed serverless Redis accessed over REST.
- **Local Worker Note:** In the free-tier deployment, the API and dashboard run on Render while the background worker runs locally, since a continuously running Render background worker requires a paid plan.

## Known Limitations

- **Read scalability:** `GET /stats` and `GET /jobs` currently use `KEYS queueforge:job:*` followed by sequential per-key `GET` calls, and the dashboard polls both every 5 seconds. `GET /jobs` is capped at the latest 10 items with no pagination or status filtering.
- **No TTL / retention policy:** Completed jobs, failed/DLQ records, and idempotency keys do not currently expire automatically.
- **Live staging pending:** The 14 staging tests (including live Upstash REST `TIME` + write behavior inside `EVAL`) have not yet been run against a real Upstash staging instance.
- **Demo security & task scope:** There is no API authentication, authorization, or rate limiting; `GET /jobs` and `GET /jobs/{job_id}` return internal `worker_token` values for active `processing` jobs; and `execute_job()` supports only the demo `process_file` task.
- **Minor implementation edges:** `FAIL_SCRIPT` truncates error messages by byte length (`string.sub`), which can split multi-byte UTF-8 characters; idempotency keys do not check payload fingerprints; `POST /jobs` has no payload-size limit; `requirements.txt` does not pin exact dependency versions; and `GET /jobs` sorts `created_at` lexicographically (exact for 32-char Rank #7 timestamps, fragile for mixed legacy formats).

## Future Improvements

- Replace `KEYS` + N+1 `GET` with atomic status counters (`queueforge:stats`), a created-time sorted-set index (`queueforge:jobs:created`), batched `MGET`, and paginated/filtered `GET /jobs`.
- Add configurable TTL/retention policies for completed jobs, DLQ records, and idempotency keys.
- Execute the 14-test staging suite against an isolated live Upstash staging instance.
- Add API authentication, authorization, rate limiting, and payload validation limits.
- Hide internal `worker_token` fields from public job read responses.
- Pin dependency versions and add CI workflows.
- Support additional task handlers, structured metrics/observability, and always-on cloud worker hosting.

## Author

**Pallavi Mali**  
B.E. – Artificial Intelligence and Machine Learning  
GitHub: https://github.com/Pallavi-vi-1234

---

**QueueForge** – Exploring reliable distributed job processing with Python, Redis, Lua, and React.
