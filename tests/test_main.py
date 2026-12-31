
import json
import time
import uuid
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor

import dotenv
import pytest
from fastapi.testclient import TestClient

import config
import main
from main import app
from tests.conftest import read_job, read_queues


client = TestClient(app)


def test_home():
    response = client.get("/")

    assert response.status_code == 200
    assert response.json()["project"] == "QueueForge"
    assert response.json()["status"] == "running"


def test_health():
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "healthy"


def test_ready_success():
    response = client.get("/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


def test_ready_success_with_pong_string(monkeypatch):
    class PongClient:
        def ping(self):
            return "PONG"

    monkeypatch.setattr(main, "redis", PongClient())
    response = client.get("/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


def test_ready_fails_when_redis_unavailable(monkeypatch):
    class FailingClient:
        def ping(self):
            raise ConnectionError("secret-token@internal-redis-host:6379")

    monkeypatch.setattr(main, "redis", FailingClient())
    response = client.get("/ready")

    assert response.status_code == 503
    assert response.json() == {"detail": "Service unavailable"}
    assert "secret-token" not in response.text
    assert "internal-redis-host" not in response.text

    # Liveness endpoint remains unaffected during Redis outages.
    health_response = client.get("/health")
    assert health_response.status_code == 200
    assert health_response.json() == {"status": "healthy"}


@pytest.mark.parametrize("bad_pong", [False, None, "ERR"])
def test_ready_fails_on_unexpected_ping_response(monkeypatch, bad_pong):
    class UnexpectedPingClient:
        def ping(self):
            return bad_pong

    monkeypatch.setattr(main, "redis", UnexpectedPingClient())
    response = client.get("/ready")

    assert response.status_code == 503
    assert response.json() == {"detail": "Service unavailable"}


def test_ready_fails_when_credentials_missing(monkeypatch):
    monkeypatch.setattr(main, "redis", None)
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **kw: False)
    monkeypatch.delenv("UPSTASH_REDIS_REST_URL", raising=False)
    monkeypatch.delenv("UPSTASH_REDIS_REST_TOKEN", raising=False)

    response = client.get("/ready")

    assert response.status_code == 503
    assert response.json() == {"detail": "Service unavailable"}
    assert "UPSTASH_REDIS_REST" not in response.text
    assert "credential" not in response.text.lower()

    health_response = client.get("/health")
    assert health_response.status_code == 200
    assert health_response.json() == {"status": "healthy"}


def test_create_job():
    response = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "pytest_test.pdf"}
        }
    )

    assert response.status_code == 200

    job = response.json()

    assert job["job_id"]
    assert job["task_name"] == "process_file"
    assert job["status"] == "queued"
    assert job["created_at"]
    assert job["updated_at"]


def test_get_nonexistent_job():
    response = client.get("/jobs/nonexistent-job-id")

    assert response.status_code == 404


def test_stats():
    response = client.get("/stats")

    assert response.status_code == 200

    stats = response.json()

    assert "total" in stats
    assert "queued" in stats
    assert "completed" in stats
    assert "failed" in stats


def test_list_jobs():
    response = client.get("/jobs")

    assert response.status_code == 200

    data = response.json()

    assert "total" in data
    assert "jobs" in data
    assert isinstance(data["jobs"], list)


def test_idempotency():
    key = f"test-{uuid.uuid4()}"

    payload = {
        "task_name": "process_file",
        "payload": {"filename": "idempotency_test.pdf"},
        "idempotency_key": key
    }

    first_response = client.post("/jobs", json=payload)
    second_response = client.post("/jobs", json=payload)

    assert first_response.status_code == 200
    assert second_response.status_code == 200

    first_job = first_response.json()
    second_job = second_response.json()

    assert first_job["job_id"] == second_job["job_id"]


def test_scheduled_job():
    future_time = datetime.now(timezone.utc) + timedelta(minutes=10)

    response = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "scheduled_test.pdf"},
            "scheduled_at": future_time.isoformat()
        }
    )

    assert response.status_code == 200

    job = response.json()

    assert job["job_id"]
    assert job["status"] == "scheduled"
    assert job["scheduled_at"]


def test_reject_past_scheduled_job():
    past_time = datetime.now(timezone.utc) - timedelta(minutes=10)

    response = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "past_test.pdf"},
            "scheduled_at": past_time.isoformat()
        }
    )

    assert response.status_code == 400


def test_concurrent_idempotency():
    key = f"concurrent-{uuid.uuid4()}"

    payload = {
        "task_name": "process_file",
        "payload": {"filename": "concurrent_test.pdf"},
        "idempotency_key": key
    }

    def submit_job():
        return client.post("/jobs", json=payload)

    with ThreadPoolExecutor(max_workers=10) as executor:
        responses = list(
            executor.map(
                lambda _: submit_job(),
                range(10)
            )
        )

    assert all(
        response.status_code == 200
        for response in responses
    )

    job_ids = {
        response.json()["job_id"]
        for response in responses
    }

    assert len(job_ids) == 1


# --------------------------------------------------
# Rank #7 Step 6: CREATE_JOB_SCRIPT Redis TIME Tests
# --------------------------------------------------

T0 = 1_700_000_000.0
ISO_0_US = "2023-11-14T22:13:20.000000+00:00"


def test_create_job_ignores_skewed_api_clock_and_formats_microseconds(
    use_fake_redis, monkeypatch
):
    class _SkewedDateTime:
        @staticmethod
        def now(tz=None):
            return datetime.fromtimestamp(T0 + 315_360_000, tz=tz or timezone.utc)

    monkeypatch.setattr(main, "datetime", _SkewedDateTime)
    monkeypatch.setattr(
        main, "current_timestamp", lambda: "2099-12-31T23:59:59.000000+00:00"
    )
    monkeypatch.setattr(time, "time", lambda: 1_700_000_000.004050)

    expected_iso = "2023-11-14T22:13:20.004050+00:00"
    response = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "skew.pdf"},
        },
    )

    assert response.status_code == 200
    job = response.json()
    assert job["status"] == "queued"
    assert job["created_at"] == expected_iso
    assert job["updated_at"] == expected_iso
    assert len(job["created_at"]) == 32
    assert job["created_at"].endswith("+00:00")

    stored = read_job(use_fake_redis, job["job_id"])
    assert stored["created_at"] == expected_iso
    assert stored["updated_at"] == expected_iso
    assert read_queues(use_fake_redis)["jobs"] == [job["job_id"]]


def test_create_scheduled_job_ignores_skewed_api_clock(
    use_fake_redis, monkeypatch
):
    # API clock is 10 years ahead of Redis TIME, so T0 + 60 looks "past" to API
    # but is in the future according to Redis TIME -> must be accepted.
    class _AheadDateTime:
        @staticmethod
        def now(tz=None):
            return datetime.fromtimestamp(T0 + 315_360_000, tz=tz or timezone.utc)

    monkeypatch.setattr(main, "datetime", _AheadDateTime)
    monkeypatch.setattr(time, "time", lambda: T0)

    future_dt = datetime.fromtimestamp(T0 + 60.0, tz=timezone.utc)
    resp_ok = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "ahead.pdf"},
            "scheduled_at": future_dt.isoformat(),
        },
    )
    assert resp_ok.status_code == 200
    created = resp_ok.json()
    assert created["status"] == "scheduled"
    assert created["created_at"] == ISO_0_US
    assert created["updated_at"] == ISO_0_US
    assert read_queues(use_fake_redis)["scheduled"] == [
        (created["job_id"], T0 + 60.0)
    ]

    # API clock is 10 years behind Redis TIME, so T0 - 60 looks "future" to API
    # but is in the past according to Redis TIME -> must be rejected.
    class _BehindDateTime:
        @staticmethod
        def now(tz=None):
            return datetime.fromtimestamp(T0 - 315_360_000, tz=tz or timezone.utc)

    monkeypatch.setattr(main, "datetime", _BehindDateTime)
    past_dt = datetime.fromtimestamp(T0 - 60.0, tz=timezone.utc)
    resp_reject = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "behind.pdf"},
            "scheduled_at": past_dt.isoformat(),
        },
    )
    assert resp_reject.status_code == 400
    assert resp_reject.json() == {"detail": "scheduled_at must be in the future"}
    assert len(read_queues(use_fake_redis)["scheduled"]) == 1


def test_create_scheduled_job_exact_microsecond_boundary(
    use_fake_redis, monkeypatch
):
    boundary = 1_798_640_734.780058
    monkeypatch.setattr(time, "time", lambda: boundary)

    for offset in (-0.000001, 0.0):
        dt = datetime.fromtimestamp(boundary + offset, tz=timezone.utc)
        resp = client.post(
            "/jobs",
            json={
                "task_name": "process_file",
                "payload": {"offset": offset},
                "scheduled_at": dt.isoformat(),
            },
        )
        assert resp.status_code == 400
        assert resp.json() == {"detail": "scheduled_at must be in the future"}

    assert read_queues(use_fake_redis)["scheduled"] == []
    assert use_fake_redis.keys(config.JOB_KEY_PATTERN) == []

    dt_ok = datetime.fromtimestamp(boundary + 0.000001, tz=timezone.utc)
    resp_ok = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"offset": 0.000001},
            "scheduled_at": dt_ok.isoformat(),
        },
    )
    assert resp_ok.status_code == 200
    created = resp_ok.json()
    assert created["status"] == "scheduled"
    assert read_queues(use_fake_redis)["scheduled"] == [
        (created["job_id"], 1_798_640_734.780059)
    ]
    assert created["created_at"] == "2026-12-30T14:25:34.780058+00:00"
    assert created["updated_at"] == "2026-12-30T14:25:34.780058+00:00"


def test_create_job_idempotency_checked_before_past_scheduled_at(
    use_fake_redis, monkeypatch
):
    clock = {"now": T0}
    monkeypatch.setattr(time, "time", lambda: clock["now"])

    idem_key = f"sched-idem-{uuid.uuid4()}"
    scheduled_dt = datetime.fromtimestamp(T0 + 30.0, tz=timezone.utc)
    payload = {
        "task_name": "process_file",
        "payload": {"filename": "retry_after_due.pdf"},
        "scheduled_at": scheduled_dt.isoformat(),
        "idempotency_key": idem_key,
    }

    first = client.post("/jobs", json=payload)
    assert first.status_code == 200
    first_job = first.json()
    assert first_job["created_at"] == ISO_0_US

    # Advance Redis TIME past scheduled_at; retrying the same idempotency key
    # must return the existing job rather than rejecting with 400.
    clock["now"] = T0 + 120.0
    second = client.post("/jobs", json=payload)
    assert second.status_code == 200
    assert second.json() == first_job

    # A different idempotency key for the now-past scheduled_at must be rejected.
    third = client.post(
        "/jobs",
        json={**payload, "idempotency_key": f"other-{uuid.uuid4()}"},
    )
    assert third.status_code == 400
    assert third.json() == {"detail": "scheduled_at must be in the future"}
    assert use_fake_redis.get(config.build_idempotency_key(idem_key)) == first_job["job_id"]
    assert len(use_fake_redis.keys(config.JOB_KEY_PATTERN)) == 1


def test_create_job_stale_idempotency_mapping_cleaned_before_past_rejection(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)
    idem_key = "stale-idem-past"
    redis_idem_key = config.build_idempotency_key(idem_key)
    use_fake_redis.set(redis_idem_key, "deleted-job-id")

    past_dt = datetime.fromtimestamp(T0 - 10.0, tz=timezone.utc)
    resp = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "stale.pdf"},
            "scheduled_at": past_dt.isoformat(),
            "idempotency_key": idem_key,
        },
    )
    assert resp.status_code == 400
    assert resp.json() == {"detail": "scheduled_at must be in the future"}
    assert use_fake_redis.get(redis_idem_key) is None
    assert use_fake_redis.keys(config.JOB_KEY_PATTERN) == []
    assert read_queues(use_fake_redis)["scheduled"] == []


def test_create_job_rejects_naive_scheduled_at_without_redis_write(use_fake_redis):
    resp = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "naive.pdf"},
            "scheduled_at": "2099-01-01T00:00:00",
        },
    )
    assert resp.status_code == 400
    assert resp.json() == {"detail": "scheduled_at must include a timezone"}
    assert use_fake_redis.keys(config.JOB_KEY_PATTERN) == []
    assert read_queues(use_fake_redis)["scheduled"] == []


@pytest.mark.parametrize("bad_score", ["invalid", "nan", "inf", "-inf"])
def test_create_job_script_rejects_invalid_scheduled_at_in_lua(
    use_fake_redis, monkeypatch, bad_score
):
    monkeypatch.setattr(time, "time", lambda: T0)
    result = use_fake_redis.eval(
        main.CREATE_JOB_SCRIPT,
        keys=[
            config.NO_IDEMPOTENCY_KEY,
            config.build_job_key("j-bad-sched"),
            config.QUEUE_NAME,
            config.SCHEDULED_QUEUE,
        ],
        args=[
            "j-bad-sched",
            json.dumps(
                {
                    "job_id": "j-bad-sched",
                    "task_name": "process_file",
                    "payload": {},
                    "status": "scheduled",
                }
            ),
            "scheduled",
            bad_score,
            "0",
        ],
    )
    assert result == "INVALID_SCHEDULED_AT"
    assert read_job(use_fake_redis, "j-bad-sched") is None
    assert read_queues(use_fake_redis)["scheduled"] == []
    assert read_queues(use_fake_redis)["jobs"] == []


def test_create_job_script_reads_redis_time_once_and_skips_on_idempotency_hit(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)

    wrapped = (
        "local __time_calls = 0\n"
        "local __orig_call = redis.call\n"
        "redis.call = function(cmd, ...)\n"
        "    if type(cmd) == 'string' and string.upper(cmd) == 'TIME' then\n"
        "        __time_calls = __time_calls + 1\n"
        "    end\n"
        "    return __orig_call(cmd, ...)\n"
        "end\n"
        + main.CREATE_JOB_SCRIPT.replace(
            "return existing_job", "return {existing_job, __time_calls}"
        )
        .replace(
            'return "SCHEDULED_AT_IN_PAST"',
            'return {"SCHEDULED_AT_IN_PAST", __time_calls}',
        )
        .replace("return job_json", "return {job_json, __time_calls}")
    )

    idem_key = config.build_idempotency_key("once-idem")
    # New queued job -> TIME called once.
    res_q = use_fake_redis.eval(
        wrapped,
        keys=[
            idem_key,
            config.build_job_key("j-once-q"),
            config.QUEUE_NAME,
            config.SCHEDULED_QUEUE,
        ],
        args=[
            "j-once-q",
            json.dumps(
                {
                    "job_id": "j-once-q",
                    "task_name": "process_file",
                    "payload": {},
                    "status": "queued",
                }
            ),
            "queued",
            "0",
            "1",
        ],
    )
    assert int(res_q[1]) == 1
    assert json.loads(res_q[0])["created_at"] == ISO_0_US

    # Idempotency hit (even with a past scheduled_at) -> TIME called zero times.
    res_hit = use_fake_redis.eval(
        wrapped,
        keys=[
            idem_key,
            config.build_job_key("j-once-dup"),
            config.QUEUE_NAME,
            config.SCHEDULED_QUEUE,
        ],
        args=[
            "j-once-dup",
            json.dumps(
                {
                    "job_id": "j-once-dup",
                    "task_name": "process_file",
                    "payload": {},
                    "status": "scheduled",
                }
            ),
            "scheduled",
            f"{T0 - 500:.6f}",
            "1",
        ],
    )
    assert int(res_hit[1]) == 0
    assert json.loads(res_hit[0])["job_id"] == "j-once-q"

    # New scheduled job -> TIME called once.
    res_s = use_fake_redis.eval(
        wrapped,
        keys=[
            config.NO_IDEMPOTENCY_KEY,
            config.build_job_key("j-once-s"),
            config.QUEUE_NAME,
            config.SCHEDULED_QUEUE,
        ],
        args=[
            "j-once-s",
            json.dumps(
                {
                    "job_id": "j-once-s",
                    "task_name": "process_file",
                    "payload": {},
                    "status": "scheduled",
                }
            ),
            "scheduled",
            f"{T0 + 60:.6f}",
            "0",
        ],
    )
    assert int(res_s[1]) == 1

    # Past scheduled job without idempotency hit -> TIME called once.
    res_past = use_fake_redis.eval(
        wrapped,
        keys=[
            config.NO_IDEMPOTENCY_KEY,
            config.build_job_key("j-once-past"),
            config.QUEUE_NAME,
            config.SCHEDULED_QUEUE,
        ],
        args=[
            "j-once-past",
            json.dumps(
                {
                    "job_id": "j-once-past",
                    "task_name": "process_file",
                    "payload": {},
                    "status": "scheduled",
                }
            ),
            "scheduled",
            f"{T0 - 1:.6f}",
            "0",
        ],
    )
    assert res_past[0] == "SCHEDULED_AT_IN_PAST"
    assert int(res_past[1]) == 1

