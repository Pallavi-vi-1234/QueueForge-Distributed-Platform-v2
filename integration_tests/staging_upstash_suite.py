"""Opt-in staging integration tests for QueueForge against Upstash Redis REST.

Safety contract:
- Stored outside ``tests/`` and intentionally NOT named ``test_*.py`` so bare
  ``pytest`` never collects it and ``tests/conftest.py`` never interferes.
- Requires explicit confirmation (``QUEUEFORGE_STAGING_CONFIRM=yes-staging-only``),
  separate staging credentials, and explicit hostname verification.
- Never calls ``load_dotenv()``, ``Redis.from_env()``, or
  ``config.create_redis_client()``.
- Isolates every test in its own ephemeral key namespace and deletes only exact
  pre-tracked keys inside that namespace.
"""

from __future__ import annotations

import json
import os
import re
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

import config  # noqa: E402
import main  # noqa: E402
from workers import worker  # noqa: E402

RUN_ID = uuid4().hex
STAGING_CONFIRM_VALUE = "yes-staging-only"
DISALLOWED_HOSTS = frozenset(
    {"offline-test.invalid", "localhost", "127.0.0.1", "::1"}
)


def _normalize_url(raw_url: str) -> tuple[str, str, int | None, str]:
    parsed = urlsplit(raw_url)
    scheme = parsed.scheme.lower()
    if scheme != "https":
        pytest.fail("QUEUEFORGE_STAGING_REDIS_URL must use https://")
    if not parsed.hostname:
        pytest.fail("QUEUEFORGE_STAGING_REDIS_URL must include a hostname")
    if parsed.username or parsed.password:
        pytest.fail("QUEUEFORGE_STAGING_REDIS_URL must not contain userinfo")
    if parsed.query or parsed.fragment:
        pytest.fail(
            "QUEUEFORGE_STAGING_REDIS_URL must not contain query or fragment"
        )
    try:
        raw_port = parsed.port
    except ValueError:
        pytest.fail("QUEUEFORGE_STAGING_REDIS_URL contains an invalid port")
    port = None if raw_port == 443 else raw_port
    hostname = parsed.hostname.lower()
    if hostname in DISALLOWED_HOSTS:
        pytest.fail("QUEUEFORGE_STAGING_REDIS_URL points to a disallowed host")
    return (scheme, hostname, port, parsed.path.rstrip("/"))


def _matches_other_env_url(
    staging_norm: tuple[str, str, int | None, str],
    env_name: str,
) -> bool:
    other = os.environ.get(env_name, "").strip()
    if not other:
        return False
    try:
        other_norm = _normalize_url_loose(other)
    except ValueError:
        pytest.fail(
            f"{env_name} is malformed; refusing to run staging tests "
            "without a valid production URL mismatch check"
        )
    return staging_norm == other_norm


def _normalize_url_loose(raw_url: str) -> tuple[str, str, int | None, str]:
    parsed = urlsplit(raw_url)
    scheme = parsed.scheme.lower()
    if not scheme or not parsed.hostname:
        raise ValueError("invalid url")
    raw_port = parsed.port
    port = None if (scheme == "https" and raw_port == 443) else raw_port
    return (
        scheme,
        parsed.hostname.lower(),
        port,
        parsed.path.rstrip("/"),
    )


def _validate_staging_env() -> tuple[str, str]:
    """Validate staging-only env vars without calling load_dotenv or logging secrets."""
    if os.environ.get("QUEUEFORGE_STAGING_CONFIRM") != STAGING_CONFIRM_VALUE:
        pytest.skip("Staging Upstash tests disabled")

    staging_url = os.environ.get("QUEUEFORGE_STAGING_REDIS_URL", "").strip()
    staging_token = os.environ.get("QUEUEFORGE_STAGING_REDIS_TOKEN", "").strip()
    expected_host = os.environ.get("QUEUEFORGE_STAGING_EXPECTED_HOST", "").strip()

    if not staging_url:
        pytest.fail("QUEUEFORGE_STAGING_REDIS_URL is required")
    if not staging_token:
        pytest.fail("QUEUEFORGE_STAGING_REDIS_TOKEN is required")
    if not expected_host:
        pytest.fail("QUEUEFORGE_STAGING_EXPECTED_HOST is required")

    staging_norm = _normalize_url(staging_url)
    if staging_norm[1] != expected_host.lower():
        pytest.fail(
            "QUEUEFORGE_STAGING_REDIS_URL host does not match "
            "QUEUEFORGE_STAGING_EXPECTED_HOST"
        )

    for forbidden_env in ("UPSTASH_REDIS_REST_URL", "QUEUEFORGE_PROD_REDIS_URL"):
        if _matches_other_env_url(staging_norm, forbidden_env):
            pytest.fail(
                f"QUEUEFORGE_STAGING_REDIS_URL matches {forbidden_env}; "
                "refusing to run against a potential production endpoint"
            )

    return staging_url, staging_token


@dataclass
class StagingNamespace:
    prefix: str
    tracked_keys: list[str] = field(default_factory=list)

    @property
    def jobs(self) -> str:
        return f"{self.prefix}jobs"

    @property
    def processing(self) -> str:
        return f"{self.prefix}processing"

    @property
    def scheduled(self) -> str:
        return f"{self.prefix}scheduled"

    @property
    def leases(self) -> str:
        return f"{self.prefix}leases"

    @property
    def dead(self) -> str:
        return f"{self.prefix}dead"

    @property
    def no_idempotency(self) -> str:
        return f"{self.prefix}idempotency:no-key"

    def track(self, key: str) -> str:
        assert key.startswith(
            self.prefix
        ), "Refusing to track key outside test namespace"
        if key not in self.tracked_keys:
            self.tracked_keys.append(key)
        return key

    def job_key(self, job_id: str) -> str:
        return self.track(f"{self.prefix}{job_id}")

    def idempotency_key(self, key: str) -> str:
        return self.track(f"{self.prefix}idempotency:{key}")

    def namespace_script(self, script: str) -> str:
        count = script.count(config.JOB_KEY_PREFIX)
        assert count == 1, (
            f"Expected exactly 1 JOB_KEY_PREFIX occurrence, found {count}"
        )
        namespaced = script.replace(config.JOB_KEY_PREFIX, self.prefix, 1)
        assert config.JOB_KEY_PREFIX not in namespaced
        return namespaced


_REDIS_ISO_UTC_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}\+00:00$"
)


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _assert_redis_iso_utc(value: str) -> float:
    assert isinstance(value, str)
    assert len(value) == 32
    assert _REDIS_ISO_UTC_RE.match(value), (
        f"Expected fixed-width UTC ISO-8601 timestamp, got {value!r}"
    )
    return datetime.fromisoformat(value).timestamp()


def _eval(client, script: str, keys: list[str], args: list[str]):
    return client.eval(script, keys=keys, args=args)


def _seed_job(client, ns: StagingNamespace, job_id: str, **fields) -> dict:
    now_iso = _iso_now()
    job = {
        "job_id": job_id,
        "task_name": "process_file",
        "payload": {"filename": f"{job_id}.pdf"},
        "status": "queued",
        "created_at": now_iso,
        "updated_at": now_iso,
    }
    job.update(fields)
    key = ns.job_key(job_id)
    client.set(key, json.dumps(job))
    return job


def _read_job(client, ns: StagingNamespace, job_id: str) -> dict | None:
    raw = client.get(ns.job_key(job_id))
    return json.loads(raw) if raw is not None else None


@pytest.fixture(scope="session")
def staging_client():
    from upstash_redis import Redis

    staging_url, staging_token = _validate_staging_env()
    return Redis(url=staging_url, token=staging_token)


@pytest.fixture
def staging_ns(staging_client):
    ns = StagingNamespace(prefix=f"queueforge:staging:{RUN_ID}:{uuid4().hex}:")
    for key in (
        ns.jobs,
        ns.processing,
        ns.scheduled,
        ns.leases,
        ns.dead,
        ns.no_idempotency,
    ):
        ns.track(key)

    try:
        yield ns
    finally:
        cleanup_errors: list[str] = []
        leaked_keys: list[str] = []

        for key in list(ns.tracked_keys):
            if not key.startswith(ns.prefix):
                cleanup_errors.append(f"refused out-of-namespace key: {key}")
                continue
            try:
                staging_client.delete(key)
            except Exception as exc:  # pragma: no cover - live cleanup guard
                cleanup_errors.append(f"delete failed ({type(exc).__name__})")

        for key in list(ns.tracked_keys):
            if not key.startswith(ns.prefix):
                continue
            try:
                if staging_client.exists(key):
                    leaked_keys.append(key)
            except Exception as exc:  # pragma: no cover - live cleanup guard
                cleanup_errors.append(f"exists check failed ({type(exc).__name__})")

        if cleanup_errors or leaked_keys:
            pytest.fail(
                f"Staging cleanup issues: errors={len(cleanup_errors)}, "
                f"leaked={len(leaked_keys)}"
            )


# --------------------------------------------------
# CONNECTIVITY & /READY
# --------------------------------------------------


def test_staging_ping_and_ready_endpoint(staging_client, monkeypatch):
    pong = staging_client.ping()
    assert pong is True or (isinstance(pong, str) and pong.upper() == "PONG")

    monkeypatch.setattr(main, "redis", staging_client)
    client = TestClient(main.app)
    response = client.get("/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


def test_staging_ready_sanitized_503_on_ping_failure(monkeypatch):
    class _FailingClient:
        def ping(self):
            raise ConnectionError("secret-token@internal-host:6379")

    monkeypatch.setattr(main, "redis", _FailingClient())
    client = TestClient(main.app)
    response = client.get("/ready")

    assert response.status_code == 503
    assert response.json() == {"detail": "Service unavailable"}
    assert "secret-token" not in response.text
    assert "internal-host" not in response.text


# --------------------------------------------------
# CREATE_JOB_SCRIPT
# --------------------------------------------------


def test_staging_create_job_immediate_scheduled_and_idempotency(
    staging_client, staging_ns
):
    script = staging_ns.namespace_script(main.CREATE_JOB_SCRIPT)

    # Immediate enqueue using namespaced no-key sentinel; timestamps come from Redis TIME.
    imm_id = f"job-imm-{uuid4().hex}"
    imm_key = staging_ns.job_key(imm_id)
    imm_payload = json.dumps(
        {
            "job_id": imm_id,
            "task_name": "process_file",
            "payload": {"filename": "imm.pdf"},
            "status": "queued",
        }
    )
    created_raw = _eval(
        staging_client,
        script,
        keys=[
            staging_ns.no_idempotency,
            imm_key,
            staging_ns.jobs,
            staging_ns.scheduled,
        ],
        args=[imm_id, imm_payload, "queued", "0", "0"],
    )
    created_imm = json.loads(created_raw)
    assert created_imm["job_id"] == imm_id
    _assert_redis_iso_utc(created_imm["created_at"])
    assert created_imm["updated_at"] == created_imm["created_at"]
    assert staging_client.lrange(staging_ns.jobs, 0, -1) == [imm_id]

    # Scheduled enqueue with fixed six-decimal score.
    sched_id = f"job-sched-{uuid4().hex}"
    sched_key = staging_ns.job_key(sched_id)
    sched_score = float(int(time.time()) + 120)
    sched_score_arg = f"{sched_score:.6f}"
    sched_payload = json.dumps(
        {
            "job_id": sched_id,
            "task_name": "process_file",
            "payload": {"filename": "sched.pdf"},
            "status": "scheduled",
        }
    )
    sched_raw = _eval(
        staging_client,
        script,
        keys=[
            staging_ns.no_idempotency,
            sched_key,
            staging_ns.jobs,
            staging_ns.scheduled,
        ],
        args=[sched_id, sched_payload, "scheduled", sched_score_arg, "0"],
    )
    created_sched = json.loads(sched_raw)
    assert created_sched["job_id"] == sched_id
    _assert_redis_iso_utc(created_sched["created_at"])
    assert created_sched["updated_at"] == created_sched["created_at"]
    assert staging_client.zscore(staging_ns.scheduled, sched_id) == pytest.approx(
        sched_score
    )

    # Past and invalid scheduled_at values are rejected in Lua without writes.
    past_id = f"job-past-{uuid4().hex}"
    past_key = staging_ns.job_key(past_id)
    past_score_arg = f"{float(int(time.time()) - 120):.6f}"
    past_payload = json.dumps(
        {
            "job_id": past_id,
            "task_name": "process_file",
            "payload": {"filename": "past.pdf"},
            "status": "scheduled",
        }
    )
    past_res = _eval(
        staging_client,
        script,
        keys=[
            staging_ns.no_idempotency,
            past_key,
            staging_ns.jobs,
            staging_ns.scheduled,
        ],
        args=[past_id, past_payload, "scheduled", past_score_arg, "0"],
    )
    assert past_res == "SCHEDULED_AT_IN_PAST"
    assert staging_client.exists(past_key) == 0
    assert staging_client.zscore(staging_ns.scheduled, past_id) is None

    invalid_res = _eval(
        staging_client,
        script,
        keys=[
            staging_ns.no_idempotency,
            past_key,
            staging_ns.jobs,
            staging_ns.scheduled,
        ],
        args=[past_id, past_payload, "scheduled", "invalid", "0"],
    )
    assert invalid_res == "INVALID_SCHEDULED_AT"
    assert staging_client.exists(past_key) == 0

    # Idempotency replay returns identical stored job (checked BEFORE past scheduled_at).
    idem_key = staging_ns.idempotency_key("dup-key")
    first_id = f"job-idem-1-{uuid4().hex}"
    second_id = f"job-idem-2-{uuid4().hex}"
    first_job_key = staging_ns.job_key(first_id)
    second_job_key = staging_ns.job_key(second_id)
    first_payload = json.dumps(
        {
            "job_id": first_id,
            "task_name": "process_file",
            "payload": {"filename": "one.pdf"},
            "status": "queued",
        }
    )
    second_payload = json.dumps(
        {
            "job_id": second_id,
            "task_name": "process_file",
            "payload": {"filename": "two.pdf"},
            "status": "queued",
        }
    )
    res1 = _eval(
        staging_client,
        script,
        keys=[idem_key, first_job_key, staging_ns.jobs, staging_ns.scheduled],
        args=[first_id, first_payload, "queued", "0", "1"],
    )
    res2 = _eval(
        staging_client,
        script,
        keys=[idem_key, second_job_key, staging_ns.jobs, staging_ns.scheduled],
        args=[second_id, second_payload, "queued", "0", "1"],
    )
    assert json.loads(res1)["job_id"] == first_id
    assert json.loads(res2)["job_id"] == first_id
    assert staging_client.exists(second_job_key) == 0

    # Replaying an existing idempotency key with a past scheduled_at still returns
    # the original stored job instead of SCHEDULED_AT_IN_PAST.
    res_idem_past = _eval(
        staging_client,
        script,
        keys=[idem_key, past_key, staging_ns.jobs, staging_ns.scheduled],
        args=[past_id, past_payload, "scheduled", past_score_arg, "1"],
    )
    assert json.loads(res_idem_past)["job_id"] == first_id
    assert staging_client.exists(past_key) == 0
    assert staging_client.zscore(staging_ns.scheduled, past_id) is None

    # Stale idempotency mapping pointing to missing job is cleaned and replaced.
    staging_client.delete(first_job_key)
    res3 = _eval(
        staging_client,
        script,
        keys=[idem_key, second_job_key, staging_ns.jobs, staging_ns.scheduled],
        args=[second_id, second_payload, "queued", "0", "1"],
    )
    created_replaced = json.loads(res3)
    assert created_replaced["job_id"] == second_id
    _assert_redis_iso_utc(created_replaced["created_at"])
    assert staging_client.get(idem_key) == second_id


# --------------------------------------------------
# PROMOTE_SCRIPT
# --------------------------------------------------


def test_staging_promote_due_future_and_stale_entries(staging_client, staging_ns):
    script = staging_ns.namespace_script(worker.PROMOTE_SCRIPT)
    now = float(int(time.time()))

    _seed_job(staging_client, staging_ns, "due", status="scheduled")
    _seed_job(staging_client, staging_ns, "boundary", status="scheduled")
    _seed_job(staging_client, staging_ns, "future", status="scheduled")
    _seed_job(staging_client, staging_ns, "stale-status", status="completed")
    staging_ns.job_key("missing")

    staging_client.zadd(
        staging_ns.scheduled,
        {
            "due": float(f"{now - 10.0:.6f}"),
            "boundary": float(f"{now - 5.0:.6f}"),
            "future": float(f"{now + 60.0:.6f}"),
            "stale-status": float(f"{now - 2.0:.6f}"),
            "missing": float(f"{now - 1.0:.6f}"),
        },
    )

    result = _eval(
        staging_client,
        script,
        keys=[staging_ns.scheduled, staging_ns.jobs],
        args=["10"],
    )
    assert [int(x) for x in result] == [2, 2, 0]
    assert set(staging_client.lrange(staging_ns.jobs, 0, -1)) == {"due", "boundary"}
    due_job = _read_job(staging_client, staging_ns, "due")
    boundary_job = _read_job(staging_client, staging_ns, "boundary")
    assert due_job["status"] == "queued"
    assert boundary_job["status"] == "queued"
    _assert_redis_iso_utc(due_job["updated_at"])
    _assert_redis_iso_utc(boundary_job["updated_at"])
    assert staging_client.zscore(staging_ns.scheduled, "future") == pytest.approx(
        now + 60.0
    )


# --------------------------------------------------
# CLAIM_SCRIPT
# --------------------------------------------------


def test_staging_claim_rpoplpush_and_empty_queue(staging_client, staging_ns):
    script = staging_ns.namespace_script(worker.CLAIM_SCRIPT)
    lease_seconds = 300.0

    empty = _eval(
        staging_client,
        script,
        keys=[staging_ns.jobs, staging_ns.processing, staging_ns.leases],
        args=["tok-empty", str(lease_seconds)],
    )
    assert empty is None

    _seed_job(staging_client, staging_ns, "j-claim", status="queued")
    staging_client.lpush(staging_ns.jobs, "j-claim")

    claimed = _eval(
        staging_client,
        script,
        keys=[staging_ns.jobs, staging_ns.processing, staging_ns.leases],
        args=["tok-1", str(lease_seconds)],
    )
    assert claimed is not None
    assert claimed[0] == "j-claim"
    job = json.loads(claimed[1])
    assert job["status"] == "processing"
    assert job["attempts"] == 1
    assert job["worker_token"] == "tok-1"
    started_epoch = _assert_redis_iso_utc(job["started_at"])
    assert job["last_started_at"] == job["started_at"]
    assert job["updated_at"] == job["started_at"]
    assert abs((job["lease_expires_at"] - started_epoch) - lease_seconds) < 0.001
    assert staging_client.lrange(staging_ns.processing, 0, -1) == ["j-claim"]
    assert staging_client.zscore(staging_ns.leases, "j-claim") == pytest.approx(
        job["lease_expires_at"], abs=1e-6
    )


# --------------------------------------------------
# COMPLETE_SCRIPT
# --------------------------------------------------


def test_staging_complete_valid_stale_and_nil_field_cleanup(
    staging_client, staging_ns
):
    script = staging_ns.namespace_script(worker.COMPLETE_SCRIPT)
    now = float(int(time.time()))
    now_iso = _iso_now()

    _seed_job(
        staging_client,
        staging_ns,
        "j-comp",
        status="processing",
        attempts=1,
        worker_token="tok-owner",
        lease_expires_at=now + 300.0,
        error="previous transient error",
        failed_at=now_iso,
    )
    staging_client.lpush(staging_ns.processing, "j-comp", "j-comp")
    staging_client.zadd(staging_ns.leases, {"j-comp": now + 300.0})

    stale = _eval(
        staging_client,
        script,
        keys=[staging_ns.processing, staging_ns.leases],
        args=["j-comp", "tok-stale", json.dumps({"ok": False})],
    )
    assert int(stale) == 0
    assert _read_job(staging_client, staging_ns, "j-comp")["status"] == "processing"

    ok = _eval(
        staging_client,
        script,
        keys=[staging_ns.processing, staging_ns.leases],
        args=["j-comp", "tok-owner", json.dumps({"ok": True})],
    )
    assert int(ok) == 1

    final = _read_job(staging_client, staging_ns, "j-comp")
    assert final["status"] == "completed"
    assert final["result"] == {"ok": True}
    _assert_redis_iso_utc(final["completed_at"])
    assert final["updated_at"] == final["completed_at"]
    for removed_field in ("worker_token", "lease_expires_at", "error", "failed_at"):
        assert removed_field not in final
    assert staging_client.lrange(staging_ns.processing, 0, -1) == []
    assert staging_client.zscore(staging_ns.leases, "j-comp") is None


# --------------------------------------------------
# FAIL_SCRIPT
# --------------------------------------------------


def test_staging_fail_delayed_retry_immediate_fallback_and_history(
    staging_client, staging_ns
):
    script = staging_ns.namespace_script(worker.FAIL_SCRIPT)
    now = float(int(time.time()))
    now_iso = _iso_now()
    retry_delay = 25.0

    _seed_job(
        staging_client,
        staging_ns,
        "j-delay",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=now + 300.0,
        last_started_at=now_iso,
    )
    staging_client.lpush(staging_ns.processing, "j-delay")
    staging_client.zadd(staging_ns.leases, {"j-delay": now + 300.0})

    # Stale token must not mutate job or append attempt_history.
    stale = _eval(
        staging_client,
        script,
        keys=[
            staging_ns.processing,
            staging_ns.jobs,
            staging_ns.leases,
            staging_ns.dead,
            staging_ns.scheduled,
        ],
        args=["j-delay", "tok-stale", "stale err", "3", str(retry_delay), "0"],
    )
    assert int(stale) == 0
    assert "attempt_history" not in _read_job(staging_client, staging_ns, "j-delay")

    # Delayed retry uses relative delay from Redis TIME and records history array.
    code = _eval(
        staging_client,
        script,
        keys=[
            staging_ns.processing,
            staging_ns.jobs,
            staging_ns.leases,
            staging_ns.dead,
            staging_ns.scheduled,
        ],
        args=["j-delay", "tok-1", "temp fail", "3", str(retry_delay), "0"],
    )
    assert int(code) == 1
    delayed = _read_job(staging_client, staging_ns, "j-delay")
    assert delayed["status"] == "scheduled"
    updated_epoch = _assert_redis_iso_utc(delayed["updated_at"])
    assert isinstance(delayed["attempt_history"], list)
    entry = delayed["attempt_history"][0]
    assert entry["outcome"] == "retry_scheduled"
    assert entry["ended_at"] == delayed["updated_at"]
    assert abs((delayed["next_retry_at"] - updated_epoch) - retry_delay) < 0.001
    assert entry["retry_at"] == pytest.approx(delayed["next_retry_at"], abs=1e-6)
    assert staging_client.zscore(staging_ns.scheduled, "j-delay") == pytest.approx(
        delayed["next_retry_at"], abs=1e-6
    )
    assert staging_client.lrange(staging_ns.jobs, 0, -1) == []

    # Immediate retry fallback when optional KEYS[5]/ARGV[5]/ARGV[6] are omitted.
    _seed_job(
        staging_client,
        staging_ns,
        "j-imm-retry",
        status="processing",
        attempts=1,
        worker_token="tok-2",
        lease_expires_at=now + 300.0,
    )
    staging_client.lpush(staging_ns.processing, "j-imm-retry")
    staging_client.zadd(staging_ns.leases, {"j-imm-retry": now + 300.0})

    imm_code = _eval(
        staging_client,
        script,
        keys=[
            staging_ns.processing,
            staging_ns.jobs,
            staging_ns.leases,
            staging_ns.dead,
        ],
        args=["j-imm-retry", "tok-2", "legacy fail", "3"],
    )
    assert int(imm_code) == 1
    imm_job = _read_job(staging_client, staging_ns, "j-imm-retry")
    assert imm_job["status"] == "queued"
    _assert_redis_iso_utc(imm_job["updated_at"])
    assert imm_job["attempt_history"][0]["outcome"] == "retry_queued"
    assert imm_job["attempt_history"][0]["ended_at"] == imm_job["updated_at"]
    assert "retry_at" not in imm_job["attempt_history"][0]
    assert staging_client.lrange(staging_ns.jobs, 0, -1) == ["j-imm-retry"]


def test_staging_fail_permanent_max_attempts_and_utf8_truncation(
    staging_client, staging_ns
):
    script = staging_ns.namespace_script(worker.FAIL_SCRIPT)
    now = float(int(time.time()))

    # Permanent failure below MAX_ATTEMPTS with long UTF-8 error.
    _seed_job(
        staging_client,
        staging_ns,
        "j-perm",
        status="processing",
        attempts=1,
        worker_token="tok-p",
        lease_expires_at=now + 300.0,
    )
    staging_client.lpush(staging_ns.processing, "j-perm")
    staging_client.zadd(staging_ns.leases, {"j-perm": now + 300.0})

    long_utf8_err = "é" * 600  # 1200 UTF-8 bytes
    perm_code = _eval(
        staging_client,
        script,
        keys=[
            staging_ns.processing,
            staging_ns.jobs,
            staging_ns.leases,
            staging_ns.dead,
            staging_ns.scheduled,
        ],
        args=["j-perm", "tok-p", long_utf8_err, "3", "0", "1"],
    )
    assert int(perm_code) == 2
    perm_job = _read_job(staging_client, staging_ns, "j-perm")
    assert perm_job["status"] == "failed"
    assert perm_job["dead_letter"] is True
    _assert_redis_iso_utc(perm_job["failed_at"])
    assert perm_job["updated_at"] == perm_job["failed_at"]
    assert "next_retry_at" not in perm_job
    entry = perm_job["attempt_history"][0]
    assert entry["outcome"] == "dead_lettered"
    assert entry["ended_at"] == perm_job["failed_at"]
    assert "retry_at" not in entry
    assert isinstance(entry["error"], str)
    assert len(entry["error"].encode("utf-8", errors="replace")) <= 1000
    assert staging_client.lrange(staging_ns.dead, 0, -1) == ["j-perm"]

    # Ordinary failure reaching MAX_ATTEMPTS with >1000 ASCII chars.
    _seed_job(
        staging_client,
        staging_ns,
        "j-max",
        status="processing",
        attempts=3,
        worker_token="tok-m",
        lease_expires_at=now + 300.0,
    )
    staging_client.lpush(staging_ns.processing, "j-max")
    staging_client.zadd(staging_ns.leases, {"j-max": now + 300.0})

    max_code = _eval(
        staging_client,
        script,
        keys=[
            staging_ns.processing,
            staging_ns.jobs,
            staging_ns.leases,
            staging_ns.dead,
            staging_ns.scheduled,
        ],
        args=["j-max", "tok-m", "x" * 1500, "3", "60.0", "0"],
    )
    assert int(max_code) == 2
    max_job = _read_job(staging_client, staging_ns, "j-max")
    assert max_job["status"] == "failed"
    assert max_job["dead_letter"] is True
    _assert_redis_iso_utc(max_job["failed_at"])
    assert max_job["updated_at"] == max_job["failed_at"]
    assert max_job["attempt_history"][0]["ended_at"] == max_job["failed_at"]
    assert len(max_job["attempt_history"][0]["error"]) == 1000


# --------------------------------------------------
# RENEW_LEASE_SCRIPT
# --------------------------------------------------


def test_staging_renew_lease_codes_0_1_2(staging_client, staging_ns):
    script = staging_ns.namespace_script(worker.RENEW_LEASE_SCRIPT)
    now = float(int(time.time()))
    initial_lease = float(f"{now + 300.0:.6f}")
    initial_iso = "2026-01-01T00:00:00.000000+00:00"

    # Missing job -> 0.
    staging_ns.job_key("j-missing")
    assert (
        int(
            _eval(
                staging_client,
                script,
                keys=[staging_ns.leases],
                args=["j-missing", "tok-1", "600"],
            )
        )
        == 0
    )

    _seed_job(
        staging_client,
        staging_ns,
        "j-renew",
        status="processing",
        attempts=1,
        worker_token="tok-owner",
        lease_expires_at=initial_lease,
        updated_at=initial_iso,
    )
    staging_client.lpush(staging_ns.processing, "j-renew")
    staging_client.zadd(staging_ns.leases, {"j-renew": initial_lease})

    # Wrong token returns 0 even with invalid/shortened duration.
    for bad_dur in ("invalid", "60"):
        assert (
            int(
                _eval(
                    staging_client,
                    script,
                    keys=[staging_ns.leases],
                    args=["j-renew", "tok-wrong", bad_dur],
                )
            )
            == 0
        )

    # Owned processing job with invalid/non-advancing duration returns 2 without mutation.
    for bad_dur in ("0", "-5", "invalid", "nan", "inf", "60"):
        assert (
            int(
                _eval(
                    staging_client,
                    script,
                    keys=[staging_ns.leases],
                    args=["j-renew", "tok-owner", bad_dur],
                )
            )
            == 2
        )
        unchanged = _read_job(staging_client, staging_ns, "j-renew")
        assert unchanged["lease_expires_at"] == pytest.approx(initial_lease)
        assert unchanged["updated_at"] == initial_iso

    # Valid relative extension returns 1 and updates both job JSON and sorted set using Redis TIME.
    assert (
        int(
            _eval(
                staging_client,
                script,
                keys=[staging_ns.leases],
                args=["j-renew", "tok-owner", "600"],
            )
        )
        == 1
    )
    renewed = _read_job(staging_client, staging_ns, "j-renew")
    renewed_epoch = _assert_redis_iso_utc(renewed["updated_at"])
    assert abs((renewed["lease_expires_at"] - renewed_epoch) - 600.0) < 0.001
    assert staging_client.zscore(staging_ns.leases, "j-renew") == pytest.approx(
        renewed["lease_expires_at"], abs=1e-6
    )

    # Non-processing status returns 0.
    completed = dict(renewed, status="completed")
    staging_client.set(staging_ns.job_key("j-renew"), json.dumps(completed))
    assert (
        int(
            _eval(
                staging_client,
                script,
                keys=[staging_ns.leases],
                args=["j-renew", "tok-owner", "900"],
            )
        )
        == 0
    )


# --------------------------------------------------
# RECOVER_SCRIPT
# --------------------------------------------------


def test_staging_recover_active_expired_dlq_and_batching(staging_client, staging_ns):
    script = staging_ns.namespace_script(worker.RECOVER_SCRIPT)
    now = float(int(time.time()))

    _seed_job(
        staging_client,
        staging_ns,
        "active",
        status="processing",
        attempts=1,
        worker_token="tok-active",
        lease_expires_at=now + 300.0,
    )
    _seed_job(
        staging_client,
        staging_ns,
        "exp-1",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=now - 30.0,
    )
    _seed_job(
        staging_client,
        staging_ns,
        "exp-2",
        status="processing",
        attempts=1,
        worker_token="tok-2",
        lease_expires_at=now - 20.0,
    )
    _seed_job(
        staging_client,
        staging_ns,
        "exp-dlq",
        status="processing",
        attempts=3,
        worker_token="tok-3",
        lease_expires_at=now - 10.0,
    )
    staging_client.lpush(staging_ns.processing, "active", "exp-1", "exp-2", "exp-dlq")
    staging_client.zadd(
        staging_ns.leases,
        {
            "active": float(f"{now + 300.0:.6f}"),
            "exp-1": float(f"{now - 30.0:.6f}"),
            "exp-2": float(f"{now - 20.0:.6f}"),
            "exp-dlq": float(f"{now - 10.0:.6f}"),
        },
    )

    batch1 = _eval(
        staging_client,
        script,
        keys=[
            staging_ns.leases,
            staging_ns.processing,
            staging_ns.jobs,
            staging_ns.dead,
        ],
        args=["3", "2"],
    )
    assert [int(x) for x in batch1] == [2, 0, 0, 1]

    batch2 = _eval(
        staging_client,
        script,
        keys=[
            staging_ns.leases,
            staging_ns.processing,
            staging_ns.jobs,
            staging_ns.dead,
        ],
        args=["3", "2"],
    )
    assert [int(x) for x in batch2] == [0, 1, 0, 0]

    assert set(staging_client.lrange(staging_ns.jobs, 0, -1)) == {"exp-1", "exp-2"}
    assert staging_client.lrange(staging_ns.dead, 0, -1) == ["exp-dlq"]
    exp_1 = _read_job(staging_client, staging_ns, "exp-1")
    exp_dlq = _read_job(staging_client, staging_ns, "exp-dlq")
    _assert_redis_iso_utc(exp_1["updated_at"])
    _assert_redis_iso_utc(exp_dlq["failed_at"])
    assert exp_dlq["updated_at"] == exp_dlq["failed_at"]
    assert _read_job(staging_client, staging_ns, "active")["status"] == "processing"
    assert staging_client.zscore(staging_ns.leases, "active") == pytest.approx(
        now + 300.0
    )


# --------------------------------------------------
# CONCURRENT HEARTBEAT & RACE TESTS
# --------------------------------------------------


def test_staging_heartbeat_concurrent_shared_client_and_ownership_loss(
    staging_client, staging_ns, monkeypatch
):
    now = float(int(time.time()))
    initial_lease = now + 10.0
    _seed_job(
        staging_client,
        staging_ns,
        "j-hb-live",
        status="processing",
        attempts=1,
        worker_token="tok-hb-1",
        lease_expires_at=initial_lease,
    )
    staging_client.lpush(staging_ns.processing, "j-hb-live")
    staging_client.zadd(staging_ns.leases, {"j-hb-live": initial_lease})

    monkeypatch.setattr(worker, "redis", staging_client)
    monkeypatch.setattr(worker, "LEASES_QUEUE", staging_ns.leases)
    monkeypatch.setattr(
        worker,
        "RENEW_LEASE_SCRIPT",
        staging_ns.namespace_script(worker.RENEW_LEASE_SCRIPT),
    )

    stop_event = threading.Event()
    ownership_lost = threading.Event()
    hb_thread = threading.Thread(
        target=worker._run_lease_heartbeat,
        args=("j-hb-live", "tok-hb-1", stop_event, ownership_lost, 0.25),
        daemon=True,
    )
    hb_thread.start()

    try:
        # Concurrently poll shared client until heartbeat extends the lease.
        deadline = time.monotonic() + 5.0
        extended = False
        while time.monotonic() < deadline:
            current = _read_job(staging_client, staging_ns, "j-hb-live")
            if current and current["lease_expires_at"] > initial_lease:
                _assert_redis_iso_utc(current["updated_at"])
                extended = True
                break
            time.sleep(0.1)
        assert extended, "Heartbeat did not extend lease over live Upstash REST"

        # Swap owner token externally and verify heartbeat detects loss and exits.
        stolen = _read_job(staging_client, staging_ns, "j-hb-live")
        stolen["worker_token"] = "tok-hb-new"
        staging_client.set(staging_ns.job_key("j-hb-live"), json.dumps(stolen))

        assert ownership_lost.wait(timeout=5.0), "Heartbeat missed ownership loss"
    finally:
        stop_event.set()
        hb_thread.join(timeout=5.0)

    assert not hb_thread.is_alive()
    final = _read_job(staging_client, staging_ns, "j-hb-live")
    assert final["worker_token"] == "tok-hb-new"


def test_staging_heartbeat_backward_clock_preserves_ownership(
    staging_client, staging_ns, monkeypatch
):
    # Under Rank #7, RENEW_LEASE_SCRIPT reads Redis TIME (not worker.datetime).
    # Simulate a non-advancing lease (code 2) by seeding a lease further ahead
    # than Redis TIME + LEASE_SECONDS, then lowering it to simulate Redis TIME
    # catching up so renewal resumes (code 1).
    base_time = float(int(time.time()))
    initial_lease = float(f"{base_time + worker.LEASE_SECONDS + 120.0:.6f}")
    _seed_job(
        staging_client,
        staging_ns,
        "j-hb-clock",
        status="processing",
        attempts=1,
        worker_token="tok-clock",
        lease_expires_at=initial_lease,
    )
    staging_client.lpush(staging_ns.processing, "j-hb-clock")
    staging_client.zadd(staging_ns.leases, {"j-hb-clock": initial_lease})

    monkeypatch.setattr(worker, "redis", staging_client)
    monkeypatch.setattr(worker, "LEASES_QUEUE", staging_ns.leases)
    monkeypatch.setattr(
        worker,
        "RENEW_LEASE_SCRIPT",
        staging_ns.namespace_script(worker.RENEW_LEASE_SCRIPT),
    )

    backward_seen = threading.Event()
    extended_seen = threading.Event()
    real_eval = worker.redis_eval

    def _spy_eval(script, keys=None, args=None):
        res = real_eval(script, keys=keys, args=args)
        code = int(res) if res is not None else 0
        if code == 2:
            backward_seen.set()
        elif code == 1 and backward_seen.is_set():
            extended_seen.set()
        return res

    monkeypatch.setattr(worker, "redis_eval", _spy_eval)

    stop_event = threading.Event()
    ownership_lost = threading.Event()
    hb_thread = threading.Thread(
        target=worker._run_lease_heartbeat,
        args=("j-hb-clock", "tok-clock", stop_event, ownership_lost, 0.25),
        daemon=True,
    )
    hb_thread.start()

    try:
        assert backward_seen.wait(timeout=5.0), "Never observed return code 2"
        assert not ownership_lost.is_set()
        mid = _read_job(staging_client, staging_ns, "j-hb-clock")
        assert mid["lease_expires_at"] == pytest.approx(initial_lease)

        # Lower stored lease below Redis TIME + LEASE_SECONDS so renewal advances again.
        caught_up_lease = float(f"{base_time + 10.0:.6f}")
        updated = dict(mid, lease_expires_at=caught_up_lease)
        staging_client.set(staging_ns.job_key("j-hb-clock"), json.dumps(updated))
        staging_client.zadd(staging_ns.leases, {"j-hb-clock": caught_up_lease})

        assert extended_seen.wait(timeout=5.0), "Heartbeat did not resume extending"
        assert not ownership_lost.is_set()
        renewed = _read_job(staging_client, staging_ns, "j-hb-clock")
        renewed_epoch = _assert_redis_iso_utc(renewed["updated_at"])
        assert (
            abs((renewed["lease_expires_at"] - renewed_epoch) - worker.LEASE_SECONDS)
            < 0.001
        )
    finally:
        stop_event.set()
        hb_thread.join(timeout=5.0)

    assert not hb_thread.is_alive()


def test_staging_concurrent_renew_vs_recover_race(staging_client, staging_ns):
    renew_script = staging_ns.namespace_script(worker.RENEW_LEASE_SCRIPT)
    recover_script = staging_ns.namespace_script(worker.RECOVER_SCRIPT)
    now = float(int(time.time()))

    _seed_job(
        staging_client,
        staging_ns,
        "j-race-rr",
        status="processing",
        attempts=1,
        worker_token="tok-race",
        lease_expires_at=float(f"{now - 5.0:.6f}"),
    )
    staging_client.lpush(staging_ns.processing, "j-race-rr")
    staging_client.zadd(staging_ns.leases, {"j-race-rr": float(f"{now - 5.0:.6f}")})

    barrier = threading.Barrier(2, timeout=10.0)
    results: dict[str, object] = {}
    errors: dict[str, BaseException] = {}
    errors_lock = threading.Lock()

    def _run_renew():
        try:
            barrier.wait()
            results["renew"] = int(
                _eval(
                    staging_client,
                    renew_script,
                    keys=[staging_ns.leases],
                    args=["j-race-rr", "tok-race", "300"],
                )
            )
        except BaseException as exc:
            with errors_lock:
                errors["renew"] = exc

    def _run_recover():
        try:
            barrier.wait()
            rec = _eval(
                staging_client,
                recover_script,
                keys=[
                    staging_ns.leases,
                    staging_ns.processing,
                    staging_ns.jobs,
                    staging_ns.dead,
                ],
                args=["3", "10"],
            )
            results["recovered"] = int(rec[0])
        except BaseException as exc:
            with errors_lock:
                errors["recover"] = exc

    t1 = threading.Thread(target=_run_renew, name="race-renew")
    t2 = threading.Thread(target=_run_recover, name="race-recover")
    t1.start()
    t2.start()
    t1.join(timeout=10.0)
    t2.join(timeout=10.0)
    assert not t1.is_alive() and not t2.is_alive(), "Race thread did not terminate"
    if errors:
        raise next(iter(errors.values()))

    renew_code = results["renew"]
    recovered_count = results["recovered"]
    assert (renew_code == 1 and recovered_count == 0) or (
        renew_code == 0 and recovered_count == 1
    )

    final = _read_job(staging_client, staging_ns, "j-race-rr")
    updated_epoch = _assert_redis_iso_utc(final["updated_at"])
    if renew_code == 1:
        assert final["status"] == "processing"
        assert abs((final["lease_expires_at"] - updated_epoch) - 300.0) < 0.001
        assert staging_client.zscore(staging_ns.leases, "j-race-rr") == pytest.approx(
            final["lease_expires_at"], abs=1e-6
        )
        assert staging_client.lrange(staging_ns.jobs, 0, -1) == []
    else:
        assert final["status"] == "queued"
        assert staging_client.lrange(staging_ns.jobs, 0, -1) == ["j-race-rr"]
        assert staging_client.lrange(staging_ns.processing, 0, -1) == []
        assert staging_client.zscore(staging_ns.leases, "j-race-rr") is None


def test_staging_concurrent_complete_vs_recover_race(staging_client, staging_ns):
    complete_script = staging_ns.namespace_script(worker.COMPLETE_SCRIPT)
    recover_script = staging_ns.namespace_script(worker.RECOVER_SCRIPT)
    now = float(int(time.time()))

    _seed_job(
        staging_client,
        staging_ns,
        "j-race-cr",
        status="processing",
        attempts=1,
        worker_token="tok-race",
        lease_expires_at=float(f"{now - 5.0:.6f}"),
    )
    staging_client.lpush(staging_ns.processing, "j-race-cr")
    staging_client.zadd(staging_ns.leases, {"j-race-cr": float(f"{now - 5.0:.6f}")})

    barrier = threading.Barrier(2, timeout=10.0)
    results: dict[str, object] = {}
    errors: dict[str, BaseException] = {}
    errors_lock = threading.Lock()

    def _run_complete():
        try:
            barrier.wait()
            results["completed"] = int(
                _eval(
                    staging_client,
                    complete_script,
                    keys=[staging_ns.processing, staging_ns.leases],
                    args=["j-race-cr", "tok-race", json.dumps({"ok": True})],
                )
            )
        except BaseException as exc:
            with errors_lock:
                errors["complete"] = exc

    def _run_recover():
        try:
            barrier.wait()
            rec = _eval(
                staging_client,
                recover_script,
                keys=[
                    staging_ns.leases,
                    staging_ns.processing,
                    staging_ns.jobs,
                    staging_ns.dead,
                ],
                args=["3", "10"],
            )
            results["recovered"] = int(rec[0])
        except BaseException as exc:
            with errors_lock:
                errors["recover"] = exc

    t1 = threading.Thread(target=_run_complete, name="race-complete")
    t2 = threading.Thread(target=_run_recover, name="race-recover")
    t1.start()
    t2.start()
    t1.join(timeout=10.0)
    t2.join(timeout=10.0)
    assert not t1.is_alive() and not t2.is_alive(), "Race thread did not terminate"
    if errors:
        raise next(iter(errors.values()))

    completed = results["completed"]
    recovered = results["recovered"]
    assert (completed == 1 and recovered == 0) or (completed == 0 and recovered == 1)

    final = _read_job(staging_client, staging_ns, "j-race-cr")
    if completed == 1:
        assert final["status"] == "completed"
        _assert_redis_iso_utc(final["completed_at"])
        assert final["updated_at"] == final["completed_at"]
        assert staging_client.lrange(staging_ns.jobs, 0, -1) == []
    else:
        assert final["status"] == "queued"
        _assert_redis_iso_utc(final["updated_at"])
        assert staging_client.lrange(staging_ns.jobs, 0, -1) == ["j-race-cr"]
    assert staging_client.lrange(staging_ns.processing, 0, -1) == []
    assert staging_client.zscore(staging_ns.leases, "j-race-cr") is None
