from datetime import datetime, timezone


# --------------------------------------------------
# REDIS QUEUE NAMES
# --------------------------------------------------

QUEUE_NAME = "queueforge:jobs"
PROCESSING_QUEUE = "queueforge:processing"
DLQ_NAME = "queueforge:dead"
SCHEDULED_QUEUE = "queueforge:scheduled"
LEASES_QUEUE = "queueforge:leases"


# --------------------------------------------------
# REDIS KEY PREFIXES & HELPERS
# --------------------------------------------------

JOB_KEY_PREFIX = "queueforge:job:"
JOB_KEY_PATTERN = f"{JOB_KEY_PREFIX}*"

IDEMPOTENCY_KEY_PREFIX = "queueforge:idempotency:"
NO_IDEMPOTENCY_KEY = f"{IDEMPOTENCY_KEY_PREFIX}no-key"


def build_job_key(job_id: str) -> str:
    return f"{JOB_KEY_PREFIX}{job_id}"


def build_idempotency_key(key: str) -> str:
    return f"{IDEMPOTENCY_KEY_PREFIX}{key}"


def current_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def create_redis_client():
    """Load env vars and create an Upstash Redis client when first needed."""
    import os
    from dotenv import load_dotenv
    from upstash_redis import Redis

    load_dotenv()

    redis_url = os.getenv("UPSTASH_REDIS_REST_URL")
    redis_token = os.getenv("UPSTASH_REDIS_REST_TOKEN")

    if (
        not redis_url
        or not redis_url.strip()
        or not redis_token
        or not redis_token.strip()
    ):
        raise RuntimeError(
            "Redis credentials are missing: set UPSTASH_REDIS_REST_URL and "
            "UPSTASH_REDIS_REST_TOKEN"
        )

    return Redis.from_env()


# --------------------------------------------------
# SHARED LUA SERVER TIME HELPER
# --------------------------------------------------

LUA_TIME_HELPER = """
local function format_score(ts)
    return string.format('%.6f', ts)
end

local function normalize_sec_usec(sec, usec)
    sec = math.floor(sec)
    usec = math.floor(usec)
    if usec >= 1000000 or usec < 0 then
        local carry = math.floor(usec / 1000000)
        sec = sec + carry
        usec = usec - carry * 1000000
    end
    return sec, usec
end

local function format_iso_utc(sec, usec)
    sec, usec = normalize_sec_usec(sec, usec)
    local days = math.floor(sec / 86400)
    local sod = sec - days * 86400
    if sod < 0 then
        days = days - 1
        sod = sod + 86400
    end

    local hour = math.floor(sod / 3600)
    local rem = sod - hour * 3600
    local minute = math.floor(rem / 60)
    local second = rem - minute * 60

    local z = days + 719468
    local era = math.floor(z / 146097)
    local doe = z - era * 146097
    local yoe = math.floor(
        (doe - math.floor(doe / 1460) + math.floor(doe / 36524) - math.floor(doe / 146096)) / 365
    )
    local year = yoe + era * 400
    local doy = doe - (365 * yoe + math.floor(yoe / 4) - math.floor(yoe / 100))
    local mp = math.floor((5 * doy + 2) / 153)
    local day = doy - math.floor((153 * mp + 2) / 5) + 1
    local month = mp + (mp < 10 and 3 or -9)
    if month <= 2 then
        year = year + 1
    end

    return string.format(
        '%04d-%02d-%02dT%02d:%02d:%02d.%06d+00:00',
        year, month, day, hour, minute, second, usec
    )
end

local __qf_cached_time = nil

local function get_redis_time()
    if __qf_cached_time == nil then
        local t = redis.call('TIME')
        if type(t) ~= 'table' or t[1] == nil or t[2] == nil then
            error('Redis TIME returned an unexpected result')
        end
        local sec = tonumber(t[1])
        local usec = tonumber(t[2])
        if sec == nil or usec == nil then
            error('Redis TIME returned invalid numeric values')
        end
        sec, usec = normalize_sec_usec(sec, usec)
        local now = sec + (usec / 1000000)
        __qf_cached_time = {
            sec = sec,
            usec = usec,
            now = now,
            score = format_score(now),
            iso = format_iso_utc(sec, usec),
        }
    end
    return __qf_cached_time
end
"""

