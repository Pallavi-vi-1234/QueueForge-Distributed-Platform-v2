
import json
import threading
from uuid import uuid4
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from config import (
    JOB_KEY_PATTERN,
    JOB_KEY_PREFIX,
    LUA_TIME_HELPER,
    NO_IDEMPOTENCY_KEY,
    QUEUE_NAME,
    SCHEDULED_QUEUE,
    build_idempotency_key,
    build_job_key,
    create_redis_client,
    current_timestamp,
)


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

redis = None
_redis_lock = threading.Lock()


def get_redis():
    global redis
    if redis is not None:
        return redis
    with _redis_lock:
        if redis is None:
            redis = create_redis_client()
    return redis


# --------------------------------------------------
# ATOMIC JOB CREATION LUA SCRIPT
# --------------------------------------------------

CREATE_JOB_SCRIPT = (LUA_TIME_HELPER + """
local use_idempotency = ARGV[5]

-- Check existing idempotency mapping BEFORE time-based scheduling validation.
if use_idempotency == "1" then
    local existing_job_id = redis.call("GET", KEYS[1])

    if existing_job_id then
        local existing_job = redis.call(
            "GET",
            "__JOB_KEY_PREFIX__" .. existing_job_id
        )

        if existing_job then
            return existing_job
        end

        -- Remove stale mapping.
        redis.call("DEL", KEYS[1])
    end
end

local now_info = get_redis_time()

-- Validate scheduled_at against Redis TIME using fixed six-decimal precision.
local scheduled_score = nil
if ARGV[3] == "scheduled" then
    local scheduled_ts = tonumber(ARGV[4])
    if (
        scheduled_ts == nil
        or scheduled_ts ~= scheduled_ts
        or scheduled_ts >= math.huge
        or scheduled_ts <= -math.huge
    ) then
        return "INVALID_SCHEDULED_AT"
    end

    scheduled_score = format_score(scheduled_ts)
    local scheduled_num = tonumber(scheduled_score)
    if (
        scheduled_num == nil
        or scheduled_num ~= scheduled_num
        or scheduled_num >= math.huge
        or scheduled_num <= -math.huge
    ) then
        return "INVALID_SCHEDULED_AT"
    end

    if scheduled_num <= tonumber(now_info.score) then
        return "SCHEDULED_AT_IN_PAST"
    end
end

local job = cjson.decode(ARGV[2])
job["created_at"] = now_info.iso
job["updated_at"] = now_info.iso
local job_json = cjson.encode(job)

-- Store job data.
redis.call("SET", KEYS[2], job_json)

-- Enqueue or schedule the job.
if ARGV[3] == "scheduled" then
    redis.call(
        "ZADD",
        KEYS[4],
        scheduled_score,
        ARGV[1]
    )
else
    redis.call("LPUSH", KEYS[3], ARGV[1])
end

-- Store idempotency mapping.
if use_idempotency == "1" then
    redis.call("SET", KEYS[1], ARGV[1])
end

return job_json
""").replace("__JOB_KEY_PREFIX__", JOB_KEY_PREFIX)


# --------------------------------------------------
# FASTAPI APPLICATION
# --------------------------------------------------

app = FastAPI(
    title="QueueForge",
    description="A distributed job processing platform",
    version="1.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
    "http://localhost:5173",
    "https://queueforge-distributed-platform-1.onrender.com",
    "https://queueforge-dashboard-v2.onrender.com"
],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# --------------------------------------------------
# REQUEST MODEL
# --------------------------------------------------

class JobRequest(BaseModel):
    task_name: str
    payload: dict = Field(default_factory=dict)
    scheduled_at: datetime | None = None
    idempotency_key: str | None = None


# --------------------------------------------------
# HOME AND HEALTH
# --------------------------------------------------

@app.get("/")
def home():
    return {
        "project": "QueueForge",
        "message": "Distributed Job Processing Platform",
        "status": "running"
    }


@app.get("/health")
def health_check():
    return {"status": "healthy"}


@app.get("/ready")
def readiness_check():
    try:
        pong = get_redis().ping()
    except Exception:
        raise HTTPException(
            status_code=503,
            detail="Service unavailable"
        )

    if pong is not True and (
        not isinstance(pong, str) or pong.upper() != "PONG"
    ):
        raise HTTPException(
            status_code=503,
            detail="Service unavailable"
        )

    return {"status": "ready"}


# --------------------------------------------------
# ATOMIC JOB CREATION
# --------------------------------------------------

@app.post("/jobs")
def create_job(request: JobRequest):

    # Validate scheduled time timezone syntax before calling Redis.
    scheduled_timestamp_arg = "0"

    if request.scheduled_at is not None:
        scheduled_time = request.scheduled_at

        if scheduled_time.tzinfo is None:
            raise HTTPException(
                status_code=400,
                detail="scheduled_at must include a timezone"
            )

        scheduled_timestamp_arg = f"{scheduled_time.timestamp():.6f}"

    # Generate job (created_at / updated_at are set inside Lua via Redis TIME).
    job_id = str(uuid4())

    job = {
        "job_id": job_id,
        "task_name": request.task_name,
        "payload": request.payload,
        "status": "queued",
    }

    if request.scheduled_at is not None:
        job["status"] = "scheduled"
        job["scheduled_at"] = request.scheduled_at.isoformat()

    job_json = json.dumps(job)

    # Redis keys.
    idempotency_key = (
        build_idempotency_key(request.idempotency_key)
        if request.idempotency_key
        else NO_IDEMPOTENCY_KEY
    )

    job_key = build_job_key(job_id)

    # Execute atomic Redis operation.
    result = get_redis().eval(
        CREATE_JOB_SCRIPT,
        keys=[
            idempotency_key,
            job_key,
            QUEUE_NAME,
            SCHEDULED_QUEUE
        ],
        args=[
            job_id,
            job_json,
            job["status"],
            scheduled_timestamp_arg,
            "1" if request.idempotency_key else "0"
        ]
    )

    if isinstance(result, bytes):
        result = result.decode("utf-8")

    if result == "SCHEDULED_AT_IN_PAST":
        raise HTTPException(
            status_code=400,
            detail="scheduled_at must be in the future"
        )

    if result == "INVALID_SCHEDULED_AT":
        raise HTTPException(
            status_code=400,
            detail="Invalid scheduled_at timestamp"
        )

    return json.loads(result)


# --------------------------------------------------
# GET JOB DETAILS
# --------------------------------------------------

@app.get("/jobs/{job_id}")
def get_job(job_id: str):

    job_data = get_redis().get(build_job_key(job_id))

    if job_data is None:
        raise HTTPException(
            status_code=404,
            detail="Job not found"
        )

    return json.loads(job_data)


# --------------------------------------------------
# JOB STATISTICS
# --------------------------------------------------

@app.get("/stats")
def get_stats():

    client = get_redis()
    job_keys = client.keys(JOB_KEY_PATTERN)

    stats = {
        "total": 0,
        "queued": 0,
        "scheduled": 0,
        "processing": 0,
        "completed": 0,
        "failed": 0
    }

    for key in job_keys:
        job_data = client.get(key)

        if job_data:
            job = json.loads(job_data)
            status = job.get("status")

            stats["total"] += 1

            if status in stats:
                stats[status] += 1

    return stats


# --------------------------------------------------
# LIST RECENT JOBS
# --------------------------------------------------

@app.get("/jobs")
def list_jobs():

    client = get_redis()
    job_keys = client.keys(JOB_KEY_PATTERN)

    jobs = []

    for key in job_keys:
        job_data = client.get(key)

        if job_data:
            job = json.loads(job_data)
            jobs.append(job)

    jobs.sort(
        key=lambda job: job.get("created_at", ""),
        reverse=True
    )

    return {
        "total": len(jobs),
        "jobs": jobs[:10]
    }
