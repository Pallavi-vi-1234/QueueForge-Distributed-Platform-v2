
import json
import sys
import time
import uuid
import random
import logging
import signal
import threading
from pathlib import Path
from datetime import datetime, timezone

if __package__ in (None, ""):
    _PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
    if _PROJECT_ROOT not in sys.path:
        sys.path.insert(0, _PROJECT_ROOT)

from config import (
    DLQ_NAME,
    JOB_KEY_PREFIX,
    LEASES_QUEUE,
    LUA_TIME_HELPER,
    PROCESSING_QUEUE,
    QUEUE_NAME,
    SCHEDULED_QUEUE,
    create_redis_client,
    current_timestamp,
)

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
# WORKER CONFIGURATION
# --------------------------------------------------

MAX_ATTEMPTS = 3
LEASE_SECONDS = 300
HEARTBEAT_INTERVAL_SECONDS = LEASE_SECONDS / 3
HEARTBEAT_JOIN_TIMEOUT_SECONDS = 5.0

PROMOTE_BATCH_SIZE = 50
MAX_PROMOTE_BATCHES_PER_TICK = 5

RECOVERY_BATCH_SIZE = 50
MAX_RECOVERY_BATCHES_PER_TICK = 5
RECOVERY_INTERVAL_SECONDS = 10.0
RECOVERY_JITTER_RATIO = 0.2

RETRY_BASE_DELAY_SECONDS = 5.0
RETRY_MAX_DELAY_SECONDS = 300.0
RETRY_JITTER_RATIO = 0.2

shutdown_requested = False


class PermanentJobError(Exception):
    """Raised when a job fails in a way that must not be retried."""

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


def handle_shutdown(signum, frame):
    global shutdown_requested
    shutdown_requested = True
    logging.info("Shutdown signal received. Stopping worker...")


def redis_eval(script, keys=None, args=None):
    return get_redis().eval(
        script,
        keys=keys or [],
        args=args or []
    )


def next_recovery_delay(
    base_interval=RECOVERY_INTERVAL_SECONDS,
    jitter_ratio=RECOVERY_JITTER_RATIO,
):
    spread = base_interval * jitter_ratio
    return max(0.0, base_interval + random.uniform(-spread, spread))


def next_retry_delay(
    attempt,
    base_delay=RETRY_BASE_DELAY_SECONDS,
    max_delay=RETRY_MAX_DELAY_SECONDS,
    jitter_ratio=RETRY_JITTER_RATIO,
):
    try:
        normalized_attempt = int(attempt)
    except (TypeError, ValueError):
        normalized_attempt = 1

    if normalized_attempt < 1:
        normalized_attempt = 1

    try:
        exp_delay = min(max_delay, base_delay * (2 ** (normalized_attempt - 1)))
    except OverflowError:
        exp_delay = max_delay

    spread = max(0.0, exp_delay * jitter_ratio)
    return min(max_delay, max(0.0, exp_delay + random.uniform(-spread, spread)))


PROMOTE_SCRIPT = (LUA_TIME_HELPER + """
local batch_size = tonumber(ARGV[1]) or 50
if batch_size < 1 then
    batch_size = 50
end

local now_info = get_redis_time()

local jobs = redis.call(
    'ZRANGEBYSCORE', KEYS[1], '-inf', now_info.score, 'LIMIT', 0, batch_size
)

local promoted = 0
local cleaned = 0

for _, job_id in ipairs(jobs) do
    redis.call('ZREM', KEYS[1], job_id)

    local job_key = '__JOB_KEY_PREFIX__' .. job_id
    local data = redis.call('GET', job_key)

    if not data then
        cleaned = cleaned + 1
    else
        local job = cjson.decode(data)

        if job['status'] == 'scheduled' then
            job['status'] = 'queued'
            job['updated_at'] = now_info.iso

            redis.call('SET', job_key, cjson.encode(job))
            redis.call('LPUSH', KEYS[2], job_id)
            promoted = promoted + 1
        else
            cleaned = cleaned + 1
        end
    end
end

local has_more = (#jobs == batch_size) and 1 or 0
return {promoted, cleaned, has_more}
""").replace("__JOB_KEY_PREFIX__", JOB_KEY_PREFIX)


def promote_due_jobs(
    batch_size=PROMOTE_BATCH_SIZE,
    max_batches=MAX_PROMOTE_BATCHES_PER_TICK,
):
    total_promoted = 0
    total_cleaned = 0

    for _ in range(max_batches):
        if shutdown_requested:
            break

        result = redis_eval(
            PROMOTE_SCRIPT,
            keys=[SCHEDULED_QUEUE, QUEUE_NAME],
            args=[str(batch_size)],
        )

        if not result:
            break

        promoted = int(result[0])
        cleaned = int(result[1])
        has_more = int(result[2])

        total_promoted += promoted
        total_cleaned += cleaned

        if has_more == 0:
            break

    if total_promoted:
        logging.info("Promoted %s scheduled job(s)", total_promoted)

    if total_cleaned:
        logging.info("Cleaned %s stale scheduled entry/entries", total_cleaned)

    return total_promoted, total_cleaned


CLAIM_SCRIPT = (LUA_TIME_HELPER + """
local token = ARGV[1]
local lease_seconds = tonumber(ARGV[2])

if (
    lease_seconds == nil
    or lease_seconds ~= lease_seconds
    or lease_seconds <= 0
    or lease_seconds >= math.huge
) then
    error('Invalid lease duration')
end

local job_id = redis.call('RPOPLPUSH', KEYS[1], KEYS[2])

if not job_id then
    return nil
end

local job_key = '__JOB_KEY_PREFIX__' .. job_id
local data = redis.call('GET', job_key)

if not data then
    redis.call('LREM', KEYS[2], 0, job_id)
    return nil
end

local job = cjson.decode(data)

if job['status'] ~= 'queued' then
    redis.call('LREM', KEYS[2], 0, job_id)
    return nil
end

local now_info = get_redis_time()
local lease_score = format_score(now_info.now + lease_seconds)
local lease_until = tonumber(lease_score)

job['attempts'] = (job['attempts'] or 0) + 1
job['status'] = 'processing'
job['started_at'] = job['started_at'] or now_info.iso
job['last_started_at'] = now_info.iso
job['updated_at'] = now_info.iso
job['worker_token'] = token
job['lease_expires_at'] = lease_until

local updated = cjson.encode(job)

redis.call('SET', job_key, updated)
redis.call('ZADD', KEYS[3], lease_score, job_id)

return {job_id, updated}
""").replace("__JOB_KEY_PREFIX__", JOB_KEY_PREFIX)


COMPLETE_SCRIPT = (LUA_TIME_HELPER + """
local job_key = '__JOB_KEY_PREFIX__' .. ARGV[1]
local data = redis.call('GET', job_key)

if not data then
    return 0
end

local job = cjson.decode(data)

if job['worker_token'] ~= ARGV[2] then
    return 0
end

local now_info = get_redis_time()

job['status'] = 'completed'
job['result'] = cjson.decode(ARGV[3])
job['completed_at'] = now_info.iso
job['updated_at'] = now_info.iso
job['worker_token'] = nil
job['lease_expires_at'] = nil
job['error'] = nil
job['failed_at'] = nil

redis.call('SET', job_key, cjson.encode(job))
redis.call('LREM', KEYS[1], 0, ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])

return 1
""").replace("__JOB_KEY_PREFIX__", JOB_KEY_PREFIX)


RENEW_LEASE_SCRIPT = (LUA_TIME_HELPER + """
-- Return codes:
--   0: ownership lost or job unavailable (missing, not processing, wrong token)
--   1: lease renewed
--   2: invalid duration or non-advancing lease expiry while ownership is still valid
local job_key = '__JOB_KEY_PREFIX__' .. ARGV[1]
local data = redis.call('GET', job_key)

if not data then
    return 0
end

local job = cjson.decode(data)

if job['status'] ~= 'processing' then
    return 0
end

if job['worker_token'] ~= ARGV[2] then
    return 0
end

local lease_seconds = tonumber(ARGV[3])
if (
    lease_seconds == nil
    or lease_seconds ~= lease_seconds
    or lease_seconds <= 0
    or lease_seconds >= math.huge
) then
    return 2
end

local now_info = get_redis_time()
local new_lease_score = format_score(now_info.now + lease_seconds)
local new_lease_until = tonumber(new_lease_score)

local current_lease = tonumber(job['lease_expires_at'] or 0)
if current_lease == current_lease and new_lease_until < current_lease then
    return 2
end

job['lease_expires_at'] = new_lease_until
job['updated_at'] = now_info.iso

redis.call('SET', job_key, cjson.encode(job))
redis.call('ZADD', KEYS[1], new_lease_score, ARGV[1])

return 1
""").replace("__JOB_KEY_PREFIX__", JOB_KEY_PREFIX)


FAIL_SCRIPT = (LUA_TIME_HELPER + """
local job_key = '__JOB_KEY_PREFIX__' .. ARGV[1]
local data = redis.call('GET', job_key)

if not data then
    return 0
end

local job = cjson.decode(data)

if job['worker_token'] ~= ARGV[2] then
    return 0
end

local now_info = get_redis_time()

job['error'] = ARGV[3]
job['updated_at'] = now_info.iso
job['worker_token'] = nil
job['lease_expires_at'] = nil

redis.call('LREM', KEYS[1], 0, ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])

local attempts = tonumber(job['attempts'] or 0)
local attempt_started_at = job['last_started_at'] or job['started_at']

local max_error_length = 1000
local error_message = tostring(ARGV[3] or '')
if #error_message > max_error_length then
    error_message = string.sub(error_message, 1, max_error_length)
end

local history = {}
local existing_history = job['attempt_history']
if type(existing_history) == 'table' then
    local count = #existing_history
    local key_count = 0
    local is_array = true
    for _ in pairs(existing_history) do
        key_count = key_count + 1
    end
    if key_count == count then
        for i = 1, count do
            if existing_history[i] == nil then
                is_array = false
                break
            end
        end
        if is_array then
            for i = 1, count do
                history[i] = existing_history[i]
            end
        end
    end
end

local function append_history(outcome, scheduled_retry_at)
    local entry = {
        attempt = attempts,
        outcome = outcome,
        error = error_message,
        worker_token = ARGV[2],
        started_at = attempt_started_at,
        ended_at = now_info.iso,
        retry_at = scheduled_retry_at
    }
    table.insert(history, entry)
    while #history > 20 do
        table.remove(history, 1)
    end
    job['attempt_history'] = history
end

local force_permanent = (ARGV[6] == '1')
if not force_permanent and attempts < tonumber(ARGV[4]) then
    local scheduled_queue = KEYS[5]
    local retry_delay = tonumber(ARGV[5])
    local has_valid_retry_delay = (
        scheduled_queue ~= nil
        and scheduled_queue ~= ''
        and retry_delay ~= nil
        and retry_delay == retry_delay
        and retry_delay > 0
        and retry_delay < math.huge
    )

    if has_valid_retry_delay then
        local retry_score = format_score(now_info.now + retry_delay)
        local retry_at = tonumber(retry_score)
        if (
            retry_at ~= nil
            and retry_at == retry_at
            and retry_at > 0
            and retry_at < math.huge
        ) then
            job['status'] = 'scheduled'
            job['next_retry_at'] = retry_at
            append_history('retry_scheduled', retry_at)
            redis.call('SET', job_key, cjson.encode(job))
            redis.call('ZADD', scheduled_queue, retry_score, ARGV[1])
            return 1
        end
    end

    job['status'] = 'queued'
    job['next_retry_at'] = nil
    append_history('retry_queued', nil)
    redis.call('SET', job_key, cjson.encode(job))
    redis.call('LPUSH', KEYS[2], ARGV[1])
    return 1
end

job['status'] = 'failed'
job['dead_letter'] = true
job['failed_at'] = now_info.iso
job['next_retry_at'] = nil
append_history('dead_lettered', nil)

redis.call('SET', job_key, cjson.encode(job))
redis.call('LPUSH', KEYS[4], ARGV[1])

return 2
""").replace("__JOB_KEY_PREFIX__", JOB_KEY_PREFIX)


RECOVER_SCRIPT = (LUA_TIME_HELPER + """
local batch_size = tonumber(ARGV[2]) or 50
if batch_size < 1 then
    batch_size = 50
end

local now_info = get_redis_time()

local expired = redis.call(
    'ZRANGEBYSCORE', KEYS[1], '-inf', now_info.score, 'LIMIT', 0, batch_size
)

local recovered = 0
local dead_lettered = 0
local cleaned = 0

for _, job_id in ipairs(expired) do
    local job_key = '__JOB_KEY_PREFIX__' .. job_id
    local data = redis.call('GET', job_key)

    if data then
        local job = cjson.decode(data)

        if job['status'] == 'processing' then
            job['worker_token'] = nil
            job['lease_expires_at'] = nil
            job['updated_at'] = now_info.iso

            local attempts = tonumber(job['attempts'] or 0)
            local max_attempts = tonumber(ARGV[1])

            if attempts < max_attempts then
                job['status'] = 'queued'

                redis.call('SET', job_key, cjson.encode(job))
                redis.call('LREM', KEYS[2], 0, job_id)
                redis.call('LPUSH', KEYS[3], job_id)

                recovered = recovered + 1
            else
                job['status'] = 'failed'
                job['dead_letter'] = true
                job['failed_at'] = now_info.iso
                job['error'] = 'Worker lease expired; maximum attempts reached'

                redis.call('SET', job_key, cjson.encode(job))
                redis.call('LREM', KEYS[2], 0, job_id)
                redis.call('LPUSH', KEYS[4], job_id)

                dead_lettered = dead_lettered + 1
            end
        else
            redis.call('LREM', KEYS[2], 0, job_id)
            cleaned = cleaned + 1
        end
    else
        redis.call('LREM', KEYS[2], 0, job_id)
        cleaned = cleaned + 1
    end

    redis.call('ZREM', KEYS[1], job_id)
end

local has_more = (#expired == batch_size) and 1 or 0
return {recovered, dead_lettered, cleaned, has_more}
""").replace("__JOB_KEY_PREFIX__", JOB_KEY_PREFIX)


def execute_job(job):
    task_name = job["task_name"]
    payload = job["payload"]

    if task_name == "process_file":
        filename = payload.get("filename")

        if not filename:
            raise ValueError("Filename is required")

        return {
            "message": "File processing demo completed",
            "filename": filename
        }

    raise ValueError(f"Unsupported task: {task_name}")


def recover_expired_jobs(
    batch_size=RECOVERY_BATCH_SIZE,
    max_batches=MAX_RECOVERY_BATCHES_PER_TICK,
):
    total_recovered = 0
    total_dead_lettered = 0
    total_cleaned = 0

    for _ in range(max_batches):
        if shutdown_requested:
            break

        result = redis_eval(
            RECOVER_SCRIPT,
            keys=[
                LEASES_QUEUE,
                PROCESSING_QUEUE,
                QUEUE_NAME,
                DLQ_NAME
            ],
            args=[
                str(MAX_ATTEMPTS),
                str(batch_size),
            ]
        )

        if not result:
            break

        recovered = int(result[0])
        dead_lettered = int(result[1])
        cleaned = int(result[2]) if len(result) > 2 else 0
        has_more = int(result[3]) if len(result) > 3 else 0

        total_recovered += recovered
        total_dead_lettered += dead_lettered
        total_cleaned += cleaned

        if has_more == 0:
            break

    if total_recovered:
        logging.warning(
            "Recovered %s expired job(s)",
            total_recovered
        )

    if total_dead_lettered:
        logging.error(
            "Moved %s exhausted job(s) to DLQ",
            total_dead_lettered
        )

    if total_cleaned:
        logging.info(
            "Cleaned %s stale lease entry/entries",
            total_cleaned
        )

    return total_recovered, total_dead_lettered, total_cleaned


def renew_job_lease(job_id, worker_token, lease_seconds=LEASE_SECONDS):
    renewed = redis_eval(
        RENEW_LEASE_SCRIPT,
        keys=[LEASES_QUEUE],
        args=[
            job_id,
            worker_token,
            str(lease_seconds),
        ]
    )
    return int(renewed) if renewed is not None else 0


def _run_lease_heartbeat(
    job_id,
    worker_token,
    stop_event,
    ownership_lost,
    interval,
):
    wait_timeout = max(0.0, interval)
    while not stop_event.wait(timeout=wait_timeout):
        if stop_event.is_set():
            return
        try:
            renewed_code = renew_job_lease(job_id, worker_token)
        except Exception as error:
            logging.warning(
                "Job %s lease renewal error: %s",
                job_id,
                error
            )
            continue

        if renewed_code == 1:
            continue

        if renewed_code == 2:
            logging.warning(
                "Job %s lease renewal skipped: invalid or non-advancing lease expiry",
                job_id
            )
            continue

        ownership_lost.set()
        logging.warning(
            "Job %s lease renewal rejected: ownership lost",
            job_id
        )
        return


def process_next_job():
    worker_token = str(uuid.uuid4())

    claimed = redis_eval(
        CLAIM_SCRIPT,
        keys=[
            QUEUE_NAME,
            PROCESSING_QUEUE,
            LEASES_QUEUE
        ],
        args=[
            worker_token,
            str(LEASE_SECONDS)
        ]
    )

    if not claimed:
        return False

    job_id = claimed[0]
    job = json.loads(claimed[1])

    logging.info(
        "Processing job %s (attempt %s/%s)",
        job_id,
        job["attempts"],
        MAX_ATTEMPTS
    )

    stop_heartbeat = threading.Event()
    ownership_lost = threading.Event()
    heartbeat_thread = threading.Thread(
        target=_run_lease_heartbeat,
        args=(
            job_id,
            worker_token,
            stop_heartbeat,
            ownership_lost,
            HEARTBEAT_INTERVAL_SECONDS,
        ),
        name=f"heartbeat-{job_id}",
        daemon=True,
    )
    heartbeat_thread.start()

    execution_error = None
    result = None
    heartbeat_join_timed_out = False

    try:
        result = execute_job(job)
    except Exception as error:
        execution_error = error
    finally:
        stop_heartbeat.set()
        heartbeat_thread.join(timeout=HEARTBEAT_JOIN_TIMEOUT_SECONDS)
        if heartbeat_thread.is_alive():
            heartbeat_join_timed_out = True
            logging.warning(
                "Heartbeat thread for job %s did not stop before join timeout "
                "(%.1fs); skipping completion/failure update and leaving job ownership unchanged",
                job_id,
                HEARTBEAT_JOIN_TIMEOUT_SECONDS
            )

    if heartbeat_join_timed_out:
        return True

    if ownership_lost.is_set():
        logging.warning(
            "Skipping completion/failure update for job %s: ownership lost",
            job_id
        )
        return True

    if execution_error is None:
        completed = redis_eval(
            COMPLETE_SCRIPT,
            keys=[PROCESSING_QUEUE, LEASES_QUEUE],
            args=[
                job_id,
                worker_token,
                json.dumps(result)
            ]
        )

        completed_code = int(completed) if completed is not None else 0

        if completed_code == 1:
            logging.info("Job completed: %s", job_id)
        else:
            logging.warning(
                "Job %s completion rejected: ownership changed",
                job_id
            )
    else:
        is_permanent = isinstance(execution_error, PermanentJobError)
        retry_delay = (
            0.0
            if is_permanent
            else next_retry_delay(job["attempts"])
        )

        outcome = redis_eval(
            FAIL_SCRIPT,
            keys=[
                PROCESSING_QUEUE,
                QUEUE_NAME,
                LEASES_QUEUE,
                DLQ_NAME,
                SCHEDULED_QUEUE
            ],
            args=[
                job_id,
                worker_token,
                str(execution_error),
                str(MAX_ATTEMPTS),
                str(retry_delay),
                "1" if is_permanent else "0"
            ]
        )

        outcome_code = int(outcome) if outcome is not None else 0

        if outcome_code == 1:
            logging.warning("Job %s failed. Retrying.", job_id)
        elif outcome_code == 2:
            logging.error(
                "Job %s permanently failed. Moved to DLQ.",
                job_id
            )
        else:
            logging.warning(
                "Job %s failure update rejected: ownership changed",
                job_id
            )

    return True


def start_worker():
    global shutdown_requested

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    logging.info("QueueForge reliable worker started")

    try:
        recover_expired_jobs()
        next_recovery_at = time.monotonic() + next_recovery_delay()

        while not shutdown_requested:
            try:
                promote_due_jobs()

                if shutdown_requested:
                    break

                if time.monotonic() >= next_recovery_at:
                    recover_expired_jobs()
                    next_recovery_at = time.monotonic() + next_recovery_delay()

                if shutdown_requested:
                    break

                job_found = process_next_job()

                if not job_found and not shutdown_requested:
                    time.sleep(2)

            except Exception:
                logging.exception("Worker encountered an error")

                if not shutdown_requested:
                    time.sleep(5)

    finally:
        logging.info("QueueForge worker stopped gracefully")


if __name__ == "__main__":
    start_worker()
