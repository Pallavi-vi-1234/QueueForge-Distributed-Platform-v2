import json
import time

import pytest

from workers import worker
from tests.conftest import (
    assert_queueforge_invariants,
    read_job,
    read_queues,
    seed_job,
)

T0 = 1_700_000_000.0
ISO_0 = "2023-11-14T22:13:20+00:00"
ISO_0_US = "2023-11-14T22:13:20.000000+00:00"
ISO_1 = "2023-11-14T22:15:00+00:00"
ISO_1_US = "2023-11-14T22:15:00.000000+00:00"


# --------------------------------------------------
# PROMOTE_SCRIPT
# --------------------------------------------------


def test_promote_empty_scheduled_queue(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    result = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    assert [int(x) for x in result] == [0, 0, 0]
    q = read_queues(use_fake_redis)
    assert q["scheduled"] == []
    assert q["jobs"] == []


def test_promote_skips_future_jobs(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-future",
        status="scheduled",
        updated_at=ISO_0,
        schedule_score=T0 + 60,
    )
    result = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    assert [int(x) for x in result] == [0, 0, 0]
    assert read_job(use_fake_redis, "j-future")["status"] == "scheduled"
    assert read_job(use_fake_redis, "j-future")["updated_at"] == ISO_0
    q = read_queues(use_fake_redis)
    assert q["scheduled"] == [("j-future", T0 + 60)]
    assert q["jobs"] == []


def test_promote_due_job(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j-due",
        status="scheduled",
        updated_at=ISO_0,
        schedule_score=T0 - 1,
    )
    result = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    assert [int(x) for x in result] == [1, 0, 0]
    job = read_job(use_fake_redis, "j-due")
    assert job["status"] == "queued"
    assert job["updated_at"] == ISO_1_US
    q = read_queues(use_fake_redis)
    assert q["scheduled"] == []
    assert q["jobs"] == ["j-due"]


def test_promote_exact_boundary_timestamp_is_due(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-boundary",
        status="scheduled",
        schedule_score=T0,
    )
    result = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    assert [int(x) for x in result] == [1, 0, 0]
    job = read_job(use_fake_redis, "j-boundary")
    assert job["status"] == "queued"
    assert job["updated_at"] == ISO_0_US
    assert read_queues(use_fake_redis)["jobs"] == ["j-boundary"]


def test_promote_batch_preserves_score_order(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(use_fake_redis, "j1", status="scheduled", schedule_score=T0 - 10)
    seed_job(use_fake_redis, "j2", status="scheduled", schedule_score=T0 - 5)
    seed_job(use_fake_redis, "j3", status="scheduled", schedule_score=T0 + 30)

    r1 = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    r2 = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )

    assert [int(x) for x in r1] == [2, 0, 0]
    assert [int(x) for x in r2] == [0, 0, 0]
    q = read_queues(use_fake_redis)
    # LPUSH j1 then LPUSH j2 leaves j1 at tail (claimed first by RPOPLPUSH).
    assert q["jobs"] == ["j2", "j1"]
    assert q["scheduled"] == [("j3", T0 + 30)]


def test_promote_cleans_missing_job_record(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    use_fake_redis.zadd(worker.SCHEDULED_QUEUE, {"j-missing": T0 - 5})
    result = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    assert [int(x) for x in result] == [0, 1, 0]
    q = read_queues(use_fake_redis)
    assert q["scheduled"] == []
    assert q["jobs"] == []
    assert read_job(use_fake_redis, "j-missing") is None


def test_promote_cleans_non_scheduled_status_without_requeue(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-done",
        status="completed",
        updated_at=ISO_0,
        schedule_score=T0 - 5,
    )
    result = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    assert [int(x) for x in result] == [0, 1, 0]
    job = read_job(use_fake_redis, "j-done")
    assert job["status"] == "completed"
    assert job["updated_at"] == ISO_0
    q = read_queues(use_fake_redis)
    assert q["scheduled"] == []
    assert q["jobs"] == []


def test_promote_bounded_batches_drain_120_due_jobs(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    for i in range(120):
        seed_job(
            use_fake_redis,
            f"j-due-{i}",
            status="scheduled",
            schedule_score=T0 - (120 - i),
        )
    seed_job(
        use_fake_redis,
        "j-later",
        status="scheduled",
        schedule_score=T0 + 600,
    )

    b1 = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    b2 = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    b3 = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )

    assert [int(x) for x in b1] == [50, 0, 1]
    assert [int(x) for x in b2] == [50, 0, 1]
    assert [int(x) for x in b3] == [20, 0, 0]
    q = read_queues(use_fake_redis)
    assert len(q["jobs"]) == 120
    assert q["scheduled"] == [("j-later", T0 + 600)]


def test_promote_defaults_batch_size_when_omitted_or_invalid(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    for i in range(55):
        seed_job(use_fake_redis, f"j-def-{i}", status="scheduled", schedule_score=T0 - i - 1)

    b1 = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["0"],
    )
    b2 = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=[],
    )
    assert [int(x) for x in b1] == [50, 0, 1]
    assert [int(x) for x in b2] == [5, 0, 0]
    assert len(read_queues(use_fake_redis)["jobs"]) == 55


# --------------------------------------------------
# CLAIM_SCRIPT
# --------------------------------------------------


def test_claim_empty_queue_returns_none(use_fake_redis):
    result = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-1", "300"],
    )
    assert result is None
    assert read_queues(use_fake_redis)["processing"] == []
    assert read_queues(use_fake_redis)["leases"] == []


def test_claim_first_time_populates_metadata_and_lease(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(use_fake_redis, "j1", status="queued", enqueue=True)

    result = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-1", "300"],
    )
    assert result is not None
    job_id, raw = result
    assert job_id == "j1"
    claimed = json.loads(raw)
    stored = read_job(use_fake_redis, "j1")
    assert claimed == stored
    assert stored["status"] == "processing"
    assert stored["attempts"] == 1
    assert stored["started_at"] == ISO_0_US
    assert stored["last_started_at"] == ISO_0_US
    assert stored["updated_at"] == ISO_0_US
    assert stored["worker_token"] == "tok-1"
    assert stored["lease_expires_at"] == T0 + 300

    q = read_queues(use_fake_redis)
    assert q["jobs"] == []
    assert q["processing"] == ["j1"]
    assert q["leases"] == [("j1", T0 + 300)]
    assert_queueforge_invariants(use_fake_redis)


def test_claim_preserves_fifo_order(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(use_fake_redis, "j1", status="queued", enqueue=True)
    seed_job(use_fake_redis, "j2", status="queued", enqueue=True)

    first = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-1", "300"],
    )
    second = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-2", "300"],
    )
    assert first[0] == "j1"
    assert second[0] == "j2"
    assert_queueforge_invariants(use_fake_redis)


def test_claim_reclaim_preserves_started_at_and_increments_attempts(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j1",
        status="queued",
        attempts=1,
        started_at=ISO_0,
        last_started_at=ISO_0,
        enqueue=True,
    )
    result = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-2", "500"],
    )
    assert result[0] == "j1"
    job = read_job(use_fake_redis, "j1")
    assert job["attempts"] == 2
    assert job["started_at"] == ISO_0
    assert job["last_started_at"] == ISO_1_US
    assert job["worker_token"] == "tok-2"
    assert job["lease_expires_at"] == T0 + 600


def test_claim_cleans_missing_job_record(use_fake_redis):
    use_fake_redis.lpush(worker.QUEUE_NAME, "j-missing")
    result = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-1", "300"],
    )
    assert result is None
    q = read_queues(use_fake_redis)
    assert q["jobs"] == []
    assert q["processing"] == []
    assert q["leases"] == []


def test_claim_cleans_non_queued_status(use_fake_redis):
    seed_job(use_fake_redis, "j-done", status="completed", enqueue=True)
    result = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-1", "300"],
    )
    assert result is None
    assert read_job(use_fake_redis, "j-done")["status"] == "completed"
    q = read_queues(use_fake_redis)
    assert q["jobs"] == []
    assert q["processing"] == []
    assert q["leases"] == []


def test_claim_stale_tail_id_returns_none_before_valid_job(use_fake_redis):
    # Documents current CLAIM_SCRIPT behavior: pops one stale ID and returns nil,
    # leaving the valid queued job for the next CLAIM_SCRIPT invocation.
    use_fake_redis.lpush(worker.QUEUE_NAME, "j-stale")
    seed_job(use_fake_redis, "j-valid", status="queued", enqueue=True)

    r1 = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-1", "300"],
    )
    r2 = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-2", "300"],
    )
    assert r1 is None
    assert r2[0] == "j-valid"
    assert read_queues(use_fake_redis)["jobs"] == []


# --------------------------------------------------
# COMPLETE_SCRIPT
# --------------------------------------------------


def test_complete_valid_token_clears_lease_and_error_fields(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j1",
        status="processing",
        attempts=2,
        worker_token="tok-2",
        lease_expires_at=T0 + 300,
        error="previous failure",
        failed_at=ISO_0,
        add_processing=True,
        lease_score=T0 + 300,
    )
    result = worker.redis_eval(
        worker.COMPLETE_SCRIPT,
        keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["j1", "tok-2", json.dumps({"message": "ok", "count": 2})],
    )
    assert int(result) == 1
    job = read_job(use_fake_redis, "j1")
    assert job["status"] == "completed"
    assert job["result"] == {"message": "ok", "count": 2}
    assert job["completed_at"] == ISO_1_US
    assert job["updated_at"] == ISO_1_US
    for cleared in ("worker_token", "lease_expires_at", "error", "failed_at"):
        assert cleared not in job

    q = read_queues(use_fake_redis)
    assert q["processing"] == []
    assert q["leases"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_complete_missing_job_returns_zero(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j-missing")
    use_fake_redis.zadd(worker.LEASES_QUEUE, {"j-missing": T0 + 300})
    result = worker.redis_eval(
        worker.COMPLETE_SCRIPT,
        keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["j-missing", "tok-1", json.dumps({"ok": True})],
    )
    assert int(result) == 0


def test_complete_stale_token_rejected_without_mutation(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j1",
        status="processing",
        attempts=2,
        worker_token="tok-new",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    result = worker.redis_eval(
        worker.COMPLETE_SCRIPT,
        keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["j1", "tok-old", json.dumps({"from": "stale"})],
    )
    assert int(result) == 0
    job = read_job(use_fake_redis, "j1")
    assert job["status"] == "processing"
    assert job["worker_token"] == "tok-new"
    assert "result" not in job
    assert "completed_at" not in job
    q = read_queues(use_fake_redis)
    assert q["processing"] == ["j1"]
    assert q["leases"] == [("j1", T0 + 300)]


def test_complete_without_token_field_returns_zero(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(use_fake_redis, "j1", status="queued")
    result = worker.redis_eval(
        worker.COMPLETE_SCRIPT,
        keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["j1", "tok-old", json.dumps({"ok": True})],
    )
    assert int(result) == 0
    assert read_job(use_fake_redis, "j1")["status"] == "queued"


def test_complete_removes_all_duplicate_processing_entries(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j1",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j1")
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j1")

    result = worker.redis_eval(
        worker.COMPLETE_SCRIPT,
        keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["j1", "tok-1", json.dumps({"ok": True})],
    )
    assert int(result) == 1
    assert read_queues(use_fake_redis)["processing"] == []
    assert read_queues(use_fake_redis)["leases"] == []
    assert_queueforge_invariants(use_fake_redis)


# --------------------------------------------------
# FAIL_SCRIPT
# --------------------------------------------------


def test_fail_requeues_when_below_max_attempts(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j1",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j1", "tok-1", "transient error", "3"],
    )
    assert int(result) == 1
    job = read_job(use_fake_redis, "j1")
    assert job["status"] == "queued"
    assert job["attempts"] == 1
    assert job["error"] == "transient error"
    assert job["updated_at"] == ISO_1_US
    assert "worker_token" not in job
    assert "lease_expires_at" not in job
    assert "dead_letter" not in job
    assert "failed_at" not in job

    q = read_queues(use_fake_redis)
    assert q["processing"] == []
    assert q["leases"] == []
    assert q["jobs"] == ["j1"]
    assert q["dead"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_fail_moves_to_dlq_at_max_attempts(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j1",
        status="processing",
        attempts=3,
        worker_token="tok-3",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j1", "tok-3", "fatal error", "3"],
    )
    assert int(result) == 2
    job = read_job(use_fake_redis, "j1")
    assert job["status"] == "failed"
    assert job["dead_letter"] is True
    assert job["failed_at"] == ISO_1_US
    assert job["updated_at"] == ISO_1_US
    assert job["error"] == "fatal error"
    assert "worker_token" not in job
    assert "lease_expires_at" not in job

    q = read_queues(use_fake_redis)
    assert q["processing"] == []
    assert q["leases"] == []
    assert q["jobs"] == []
    assert q["dead"] == ["j1"]
    assert_queueforge_invariants(use_fake_redis)


def test_fail_respects_custom_max_attempts(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j1",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j1", "tok-1", "fail-fast", "1"],
    )
    assert int(result) == 2
    assert read_job(use_fake_redis, "j1")["status"] == "failed"
    assert read_queues(use_fake_redis)["dead"] == ["j1"]


def test_fail_missing_job_returns_zero(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j-missing", "tok-1", "err", "3"],
    )
    assert int(result) == 0


def test_fail_stale_token_rejected_without_mutation(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j1",
        status="processing",
        attempts=3,
        worker_token="tok-new",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j1", "tok-old", "stale error", "3"],
    )
    assert int(result) == 0
    job = read_job(use_fake_redis, "j1")
    assert job["status"] == "processing"
    assert job["worker_token"] == "tok-new"
    assert "error" not in job
    q = read_queues(use_fake_redis)
    assert q["processing"] == ["j1"]
    assert q["leases"] == [("j1", T0 + 300)]
    assert q["jobs"] == []
    assert q["dead"] == []


def test_fail_missing_attempts_defaults_to_zero(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j-no-attempts",
        status="processing",
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j-no-attempts", "tok-1", "transient error", "3"],
    )
    assert int(result) == 1
    job = read_job(use_fake_redis, "j-no-attempts")
    assert job["status"] == "queued"
    assert job["error"] == "transient error"
    assert "worker_token" not in job
    assert "lease_expires_at" not in job
    assert read_queues(use_fake_redis)["jobs"] == ["j-no-attempts"]
    assert read_queues(use_fake_redis)["processing"] == []
    assert read_queues(use_fake_redis)["leases"] == []


def test_fail_removes_all_duplicate_processing_entries(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j-dup-fail",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j-dup-fail")
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j-dup-fail")

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j-dup-fail", "tok-1", "err", "3"],
    )
    assert int(result) == 1
    q = read_queues(use_fake_redis)
    assert q["processing"] == []
    assert q["leases"] == []
    assert q["jobs"] == ["j-dup-fail"]
    assert_queueforge_invariants(use_fake_redis)


def test_fail_schedules_delayed_retry_with_exact_score(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    delay_seconds = 12.5
    retry_at = T0 + delay_seconds
    seed_job(
        use_fake_redis,
        "j-delay",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j-delay")

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=["j-delay", "tok-1", "transient error", "3", str(delay_seconds)],
    )
    assert int(result) == 1

    job = read_job(use_fake_redis, "j-delay")
    assert job["status"] == "scheduled"
    assert job["next_retry_at"] == retry_at
    assert job["error"] == "transient error"
    assert job["updated_at"] == ISO_0_US
    assert "worker_token" not in job
    assert "lease_expires_at" not in job
    assert "dead_letter" not in job
    assert "failed_at" not in job

    q = read_queues(use_fake_redis)
    assert q["processing"] == []
    assert q["leases"] == []
    assert q["jobs"] == []
    assert q["dead"] == []
    assert q["scheduled"] == [("j-delay", retry_at)]
    assert_queueforge_invariants(use_fake_redis)


def test_fail_delayed_retry_promoted_only_when_due(use_fake_redis, monkeypatch):
    clock = {"now": T0}
    monkeypatch.setattr(time, "time", lambda: clock["now"])
    delay_seconds = 30.0
    retry_at = T0 + delay_seconds
    seed_job(
        use_fake_redis,
        "j-retry-promote",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )

    fail_res = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=["j-retry-promote", "tok-1", "temporary glitch", "3", str(delay_seconds)],
    )
    assert int(fail_res) == 1

    clock["now"] = retry_at - 0.000001
    early = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    assert [int(x) for x in early] == [0, 0, 0]
    assert read_job(use_fake_redis, "j-retry-promote")["status"] == "scheduled"
    assert read_queues(use_fake_redis)["jobs"] == []
    assert read_queues(use_fake_redis)["scheduled"] == [("j-retry-promote", retry_at)]

    clock["now"] = retry_at
    due = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    assert [int(x) for x in due] == [1, 0, 0]
    assert read_job(use_fake_redis, "j-retry-promote")["status"] == "queued"
    q = read_queues(use_fake_redis)
    assert q["scheduled"] == []
    assert q["jobs"] == ["j-retry-promote"]
    assert_queueforge_invariants(use_fake_redis)


@pytest.mark.parametrize(
    ("include_scheduled_key", "retry_arg"),
    [
        (False, None),
        (True, None),
        (False, "30"),
        (True, "0"),
        (True, "-10"),
        (True, "invalid"),
        (True, "nan"),
        (True, "inf"),
    ],
)
def test_fail_immediate_retry_when_schedule_args_absent_or_invalid(
    use_fake_redis, monkeypatch, include_scheduled_key, retry_arg
):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j-imm",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    keys = [
        worker.PROCESSING_QUEUE,
        worker.QUEUE_NAME,
        worker.LEASES_QUEUE,
        worker.DLQ_NAME,
    ]
    if include_scheduled_key:
        keys.append(worker.SCHEDULED_QUEUE)

    args = ["j-imm", "tok-1", "transient error", "3"]
    if retry_arg is not None:
        args.append(retry_arg)

    result = worker.redis_eval(worker.FAIL_SCRIPT, keys=keys, args=args)
    assert int(result) == 1

    job = read_job(use_fake_redis, "j-imm")
    assert job["status"] == "queued"
    assert job["updated_at"] == ISO_1_US
    assert "next_retry_at" not in job
    q = read_queues(use_fake_redis)
    assert q["jobs"] == ["j-imm"]
    assert q["scheduled"] == []
    assert q["processing"] == []
    assert q["leases"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_fail_moves_to_dlq_at_max_attempts_even_with_retry_at(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j-dlq-retry",
        status="processing",
        attempts=3,
        worker_token="tok-3",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    raw = json.loads(use_fake_redis.get("queueforge:job:j-dlq-retry"))
    raw["next_retry_at"] = T0 - 5
    use_fake_redis.set("queueforge:job:j-dlq-retry", json.dumps(raw))

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=["j-dlq-retry", "tok-3", "fatal error", "3", "60"],
    )
    assert int(result) == 2

    job = read_job(use_fake_redis, "j-dlq-retry")
    assert job["status"] == "failed"
    assert job["dead_letter"] is True
    assert job["failed_at"] == ISO_1_US
    assert job["updated_at"] == ISO_1_US
    assert "next_retry_at" not in job
    q = read_queues(use_fake_redis)
    assert q["dead"] == ["j-dlq-retry"]
    assert q["scheduled"] == []
    assert q["jobs"] == []
    assert q["processing"] == []
    assert q["leases"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_fail_stale_token_rejected_without_scheduling_retry(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j-stale-delay",
        status="processing",
        attempts=1,
        worker_token="tok-new",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=["j-stale-delay", "tok-old", "stale error", "3", "60"],
    )
    assert int(result) == 0

    job = read_job(use_fake_redis, "j-stale-delay")
    assert job["status"] == "processing"
    assert job["worker_token"] == "tok-new"
    assert "error" not in job
    assert "next_retry_at" not in job
    q = read_queues(use_fake_redis)
    assert q["scheduled"] == []
    assert q["jobs"] == []
    assert q["dead"] == []
    assert q["processing"] == ["j-stale-delay"]
    assert q["leases"] == [("j-stale-delay", T0 + 300)]


def test_fail_first_failure_creates_attempt_history(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j-hist-first",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        started_at=ISO_0,
        last_started_at=ISO_0,
        add_processing=True,
        lease_score=T0 + 300,
    )

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j-hist-first", "tok-1", "boom", "3"],
    )
    assert int(result) == 1

    history = read_job(use_fake_redis, "j-hist-first")["attempt_history"]
    assert history == [
        {
            "attempt": 1,
            "outcome": "retry_queued",
            "error": "boom",
            "worker_token": "tok-1",
            "started_at": ISO_0,
            "ended_at": ISO_1_US,
        }
    ]
    assert_queueforge_invariants(use_fake_redis)


def test_fail_multiple_failures_append_history_in_order(use_fake_redis, monkeypatch):
    retry_at_1 = T0 + 6.0
    t1_start = "2023-11-14T22:13:20.000000+00:00"
    t1_end = "2023-11-14T22:13:21.000000+00:00"
    t2_start = "2023-11-14T22:13:26.000000+00:00"
    t2_end = "2023-11-14T22:13:27.000000+00:00"
    t3_start = "2023-11-14T22:13:28.000000+00:00"
    t3_end = "2023-11-14T22:13:29.000000+00:00"
    clock = {"now": T0}
    monkeypatch.setattr(time, "time", lambda: clock["now"])

    seed_job(use_fake_redis, "j-hist-seq", status="queued", enqueue=True)

    # Attempt 1 -> retry_scheduled (+5s from T0 + 1 = T0 + 6)
    worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-1", "300"],
    )
    clock["now"] = T0 + 1.0
    assert int(
        worker.redis_eval(
            worker.FAIL_SCRIPT,
            keys=[
                worker.PROCESSING_QUEUE,
                worker.QUEUE_NAME,
                worker.LEASES_QUEUE,
                worker.DLQ_NAME,
                worker.SCHEDULED_QUEUE,
            ],
            args=["j-hist-seq", "tok-1", "err-1", "3", "5"],
        )
    ) == 1

    # Promote and Attempt 2 -> retry_queued (no schedule args)
    clock["now"] = T0 + 6.0
    worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-2", "300"],
    )
    clock["now"] = T0 + 7.0
    assert int(
        worker.redis_eval(
            worker.FAIL_SCRIPT,
            keys=[
                worker.PROCESSING_QUEUE,
                worker.QUEUE_NAME,
                worker.LEASES_QUEUE,
                worker.DLQ_NAME,
            ],
            args=["j-hist-seq", "tok-2", "err-2", "3"],
        )
    ) == 1

    # Attempt 3 -> dead_lettered
    clock["now"] = T0 + 8.0
    worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-3", "300"],
    )
    clock["now"] = T0 + 9.0
    assert int(
        worker.redis_eval(
            worker.FAIL_SCRIPT,
            keys=[
                worker.PROCESSING_QUEUE,
                worker.QUEUE_NAME,
                worker.LEASES_QUEUE,
                worker.DLQ_NAME,
                worker.SCHEDULED_QUEUE,
            ],
            args=["j-hist-seq", "tok-3", "err-3", "3", "999"],
        )
    ) == 2

    job = read_job(use_fake_redis, "j-hist-seq")
    assert job["attempt_history"] == [
        {
            "attempt": 1,
            "outcome": "retry_scheduled",
            "error": "err-1",
            "worker_token": "tok-1",
            "started_at": t1_start,
            "ended_at": t1_end,
            "retry_at": retry_at_1,
        },
        {
            "attempt": 2,
            "outcome": "retry_queued",
            "error": "err-2",
            "worker_token": "tok-2",
            "started_at": t2_start,
            "ended_at": t2_end,
        },
        {
            "attempt": 3,
            "outcome": "dead_lettered",
            "error": "err-3",
            "worker_token": "tok-3",
            "started_at": t3_start,
            "ended_at": t3_end,
        },
    ]
    assert_queueforge_invariants(use_fake_redis)


def test_fail_attempt_history_capped_at_20_entries(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j-hist-cap",
        status="processing",
        attempts=23,
        worker_token="tok-23",
        lease_expires_at=T0 + 300,
        last_started_at=ISO_0,
        add_processing=True,
        lease_score=T0 + 300,
    )
    raw = json.loads(use_fake_redis.get("queueforge:job:j-hist-cap"))
    raw["attempt_history"] = [
        {
            "attempt": i,
            "outcome": "retry_queued",
            "error": f"old-{i}",
            "worker_token": f"tok-{i}",
            "ended_at": ISO_0,
        }
        for i in range(1, 23)
    ]
    use_fake_redis.set("queueforge:job:j-hist-cap", json.dumps(raw))

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j-hist-cap", "tok-23", "err-23", "30"],
    )
    assert int(result) == 1

    history = read_job(use_fake_redis, "j-hist-cap")["attempt_history"]
    assert len(history) == 20
    assert [entry["attempt"] for entry in history] == list(range(4, 24))
    assert history[-1]["error"] == "err-23"


def test_fail_truncates_long_error_message_in_history(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    long_error = "x" * 1500
    seed_job(
        use_fake_redis,
        "j-hist-long",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j-hist-long", "tok-1", long_error, "3"],
    )
    assert int(result) == 1

    history = read_job(use_fake_redis, "j-hist-long")["attempt_history"]
    assert len(history) == 1
    assert len(history[0]["error"]) == 1000
    assert history[0]["error"] == "x" * 1000


@pytest.mark.parametrize(
    "bad_history",
    [
        None,
        "corrupted",
        123,
        True,
        {"not": "an array"},
        {"1": "string-keyed"},
    ],
)
def test_fail_reinitializes_malformed_attempt_history(
    use_fake_redis, monkeypatch, bad_history
):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    seed_job(
        use_fake_redis,
        "j-hist-bad",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    raw = json.loads(use_fake_redis.get("queueforge:job:j-hist-bad"))
    raw["attempt_history"] = bad_history
    use_fake_redis.set("queueforge:job:j-hist-bad", json.dumps(raw))

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j-hist-bad", "tok-1", "recovered-history", "3"],
    )
    assert int(result) == 1

    history = read_job(use_fake_redis, "j-hist-bad")["attempt_history"]
    assert isinstance(history, list)
    assert len(history) == 1
    assert history[0]["attempt"] == 1
    assert history[0]["error"] == "recovered-history"
    assert history[0]["outcome"] == "retry_queued"


def test_fail_stale_token_rejection_leaves_history_unchanged(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    existing_entry = {
        "attempt": 1,
        "outcome": "retry_scheduled",
        "error": "previous error",
        "worker_token": "tok-old",
        "started_at": ISO_0,
        "ended_at": ISO_0,
        "retry_at": T0 + 5.0,
    }
    seed_job(
        use_fake_redis,
        "j-hist-stale",
        status="processing",
        attempts=2,
        worker_token="tok-current",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    raw = json.loads(use_fake_redis.get("queueforge:job:j-hist-stale"))
    raw["attempt_history"] = [existing_entry]
    use_fake_redis.set("queueforge:job:j-hist-stale", json.dumps(raw))

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=["j-hist-stale", "tok-stale", "should-not-record", "3", "60"],
    )
    assert int(result) == 0

    job = read_job(use_fake_redis, "j-hist-stale")
    assert job["attempt_history"] == [existing_entry]
    assert job["status"] == "processing"
    assert job["worker_token"] == "tok-current"
    assert read_queues(use_fake_redis)["scheduled"] == []


def test_fail_force_permanent_moves_to_dlq_below_max_attempts(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    long_error = "p" * 1200
    seed_job(
        use_fake_redis,
        "j-perm-script",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        started_at=ISO_0,
        last_started_at=ISO_0,
        add_processing=True,
        lease_score=T0 + 300,
    )
    raw = json.loads(use_fake_redis.get("queueforge:job:j-perm-script"))
    raw["next_retry_at"] = T0 - 1
    use_fake_redis.set("queueforge:job:j-perm-script", json.dumps(raw))

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=[
            "j-perm-script",
            "tok-1",
            long_error,
            "3",
            "60",
            "1",
        ],
    )
    assert int(result) == 2

    job = read_job(use_fake_redis, "j-perm-script")
    assert job["status"] == "failed"
    assert job["dead_letter"] is True
    assert job["failed_at"] == ISO_1_US
    assert job["updated_at"] == ISO_1_US
    assert "next_retry_at" not in job
    assert "worker_token" not in job
    assert "lease_expires_at" not in job
    assert job["attempt_history"] == [
        {
            "attempt": 1,
            "outcome": "dead_lettered",
            "error": "p" * 1000,
            "worker_token": "tok-1",
            "started_at": ISO_0,
            "ended_at": ISO_1_US,
        }
    ]
    q = read_queues(use_fake_redis)
    assert q["dead"] == ["j-perm-script"]
    assert q["scheduled"] == []
    assert q["jobs"] == []
    assert q["processing"] == []
    assert q["leases"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_fail_force_permanent_stale_token_rejected(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)
    existing_entry = {
        "attempt": 1,
        "outcome": "retry_scheduled",
        "error": "prior error",
        "worker_token": "tok-prev",
        "started_at": ISO_0,
        "ended_at": ISO_0,
        "retry_at": T0 + 5.0,
    }
    seed_job(
        use_fake_redis,
        "j-perm-stale",
        status="processing",
        attempts=1,
        worker_token="tok-current",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    raw = json.loads(use_fake_redis.get("queueforge:job:j-perm-stale"))
    raw["attempt_history"] = [existing_entry]
    use_fake_redis.set("queueforge:job:j-perm-stale", json.dumps(raw))

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=[
            "j-perm-stale",
            "tok-stale",
            "should not dead-letter",
            "3",
            "0",
            "1",
        ],
    )
    assert int(result) == 0

    job = read_job(use_fake_redis, "j-perm-stale")
    assert job["status"] == "processing"
    assert job["worker_token"] == "tok-current"
    assert job["attempt_history"] == [existing_entry]
    q = read_queues(use_fake_redis)
    assert q["dead"] == []
    assert q["scheduled"] == []
    assert q["jobs"] == []
    assert q["processing"] == ["j-perm-stale"]
    assert q["leases"] == [("j-perm-stale", T0 + 300)]


def test_fail_force_permanent_flag_zero_keeps_delayed_retry(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)
    delay_seconds = 15.0
    retry_at = T0 + delay_seconds
    seed_job(
        use_fake_redis,
        "j-perm-zero",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        started_at=ISO_0,
        last_started_at=ISO_0,
        add_processing=True,
        lease_score=T0 + 300,
    )

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=[
            "j-perm-zero",
            "tok-1",
            "retryable",
            "3",
            str(delay_seconds),
            "0",
        ],
    )
    assert int(result) == 1

    job = read_job(use_fake_redis, "j-perm-zero")
    assert job["status"] == "scheduled"
    assert job["next_retry_at"] == retry_at
    assert job["attempt_history"][0]["outcome"] == "retry_scheduled"
    assert job["attempt_history"][0]["retry_at"] == retry_at
    assert read_queues(use_fake_redis)["scheduled"] == [("j-perm-zero", retry_at)]
    assert read_queues(use_fake_redis)["dead"] == []
    assert_queueforge_invariants(use_fake_redis)




# --------------------------------------------------
# RECOVER_SCRIPT
# --------------------------------------------------


def test_recover_ignores_active_leases(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-active",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    result = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3"],
    )
    assert [int(result[0]), int(result[1])] == [0, 0]
    assert read_job(use_fake_redis, "j-active")["status"] == "processing"
    assert read_queues(use_fake_redis)["leases"] == [("j-active", T0 + 300)]


def test_recover_exact_expiry_boundary_requeues(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-edge",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0,
        add_processing=True,
        lease_score=T0,
    )
    result = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3"],
    )
    assert [int(result[0]), int(result[1])] == [1, 0]
    job = read_job(use_fake_redis, "j-edge")
    assert job["status"] == "queued"
    assert job["updated_at"] == ISO_0_US
    assert "worker_token" not in job
    assert "lease_expires_at" not in job
    q = read_queues(use_fake_redis)
    assert q["jobs"] == ["j-edge"]
    assert q["processing"] == []
    assert q["leases"] == []


def test_recover_exhausted_expired_job_moves_to_dlq(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-expired",
        status="processing",
        attempts=3,
        worker_token="tok-3",
        lease_expires_at=T0 - 1,
        add_processing=True,
        lease_score=T0 - 1,
    )
    result = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3"],
    )
    assert [int(result[0]), int(result[1])] == [0, 1]
    job = read_job(use_fake_redis, "j-expired")
    assert job["status"] == "failed"
    assert job["dead_letter"] is True
    assert job["failed_at"] == ISO_0_US
    assert job["error"] == "Worker lease expired; maximum attempts reached"
    assert "worker_token" not in job
    assert "lease_expires_at" not in job
    assert read_queues(use_fake_redis)["dead"] == ["j-expired"]
    assert_queueforge_invariants(use_fake_redis)


def test_recover_missing_attempts_treated_as_zero(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-no-attempts",
        status="processing",
        worker_token="tok-1",
        lease_expires_at=T0 - 1,
        add_processing=True,
        lease_score=T0 - 1,
    )
    result = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3"],
    )
    assert [int(result[0]), int(result[1])] == [1, 0]
    assert read_job(use_fake_redis, "j-no-attempts")["status"] == "queued"


def test_recover_mixed_batch_and_repeat_idempotency(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-rec",
        status="processing",
        attempts=1,
        worker_token="tok-r",
        lease_expires_at=T0 - 10,
        add_processing=True,
        lease_score=T0 - 10,
    )
    seed_job(
        use_fake_redis,
        "j-dlq",
        status="processing",
        attempts=3,
        worker_token="tok-d",
        lease_expires_at=T0 - 5,
        add_processing=True,
        lease_score=T0 - 5,
    )
    seed_job(
        use_fake_redis,
        "j-live",
        status="processing",
        attempts=1,
        worker_token="tok-l",
        lease_expires_at=T0 + 200,
        add_processing=True,
        lease_score=T0 + 200,
    )
    seed_job(
        use_fake_redis,
        "j-done",
        status="completed",
        add_processing=True,
        lease_score=T0 - 1,
    )
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j-missing")
    use_fake_redis.zadd(worker.LEASES_QUEUE, {"j-missing": T0 - 2})

    r1 = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3"],
    )
    r2 = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3"],
    )

    assert [int(r1[0]), int(r1[1])] == [1, 1]
    assert [int(r2[0]), int(r2[1])] == [0, 0]
    assert [int(r1[2]), int(r1[3])] == [2, 0]
    assert [int(r2[2]), int(r2[3])] == [0, 0]

    q = read_queues(use_fake_redis)
    assert q["jobs"] == ["j-rec"]
    assert q["dead"] == ["j-dlq"]
    assert q["processing"] == ["j-live"]
    assert q["leases"] == [("j-live", T0 + 200)]
    assert read_job(use_fake_redis, "j-done")["status"] == "completed"
    assert_queueforge_invariants(use_fake_redis)


def test_recover_removes_all_duplicate_processing_entries(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-dup-rec",
        status="processing",
        attempts=1,
        worker_token="tok-r",
        lease_expires_at=T0 - 10,
        add_processing=True,
        lease_score=T0 - 10,
    )
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j-dup-rec")

    seed_job(
        use_fake_redis,
        "j-dup-dlq",
        status="processing",
        attempts=3,
        worker_token="tok-d",
        lease_expires_at=T0 - 5,
        add_processing=True,
        lease_score=T0 - 5,
    )
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j-dup-dlq")

    seed_job(
        use_fake_redis,
        "j-dup-done",
        status="completed",
        add_processing=True,
        lease_score=T0 - 2,
    )
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j-dup-done")

    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j-dup-missing")
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j-dup-missing")
    use_fake_redis.zadd(worker.LEASES_QUEUE, {"j-dup-missing": T0 - 1})

    result = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3", "50"],
    )
    assert [int(x) for x in result] == [1, 1, 2, 0]
    q = read_queues(use_fake_redis)
    assert q["processing"] == []
    assert q["leases"] == []
    assert q["jobs"] == ["j-dup-rec"]
    assert q["dead"] == ["j-dup-dlq"]
    assert_queueforge_invariants(use_fake_redis)


def test_recover_bounded_batches_drain_120_expired_jobs(use_fake_redis, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: T0)
    for i in range(120):
        seed_job(
            use_fake_redis,
            f"j-exp-{i}",
            status="processing",
            attempts=1 if i % 2 == 0 else 3,
            worker_token=f"tok-{i}",
            lease_expires_at=T0 - (120 - i),
            add_processing=True,
            lease_score=T0 - (120 - i),
        )
    seed_job(
        use_fake_redis,
        "j-active",
        status="processing",
        attempts=1,
        worker_token="tok-live",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )

    b1 = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3", "50"],
    )
    b2 = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3", "50"],
    )
    b3 = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3", "50"],
    )

    assert [int(x) for x in b1] == [25, 25, 0, 1]
    assert [int(x) for x in b2] == [25, 25, 0, 1]
    assert [int(x) for x in b3] == [10, 10, 0, 0]

    q = read_queues(use_fake_redis)
    assert len(q["jobs"]) == 60
    assert len(q["dead"]) == 60
    assert q["processing"] == ["j-active"]
    assert q["leases"] == [("j-active", T0 + 300)]
    assert_queueforge_invariants(use_fake_redis)


def test_recover_defaults_batch_size_when_omitted_or_invalid(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)
    for i in range(55):
        seed_job(
            use_fake_redis,
            f"j-def-exp-{i}",
            status="processing",
            attempts=1,
            worker_token=f"tok-{i}",
            lease_expires_at=T0 - i - 1,
            add_processing=True,
            lease_score=T0 - i - 1,
        )

    b1 = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3", "-5"],
    )
    b2 = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3"],
    )
    assert [int(x) for x in b1] == [50, 0, 0, 1]
    assert [int(x) for x in b2] == [5, 0, 0, 0]
    assert len(read_queues(use_fake_redis)["jobs"]) == 55
    assert_queueforge_invariants(use_fake_redis)


def test_claim_removes_all_duplicate_processing_entries_on_cleanup(use_fake_redis):
    use_fake_redis.lpush(worker.PROCESSING_QUEUE, "j-dup-stale")
    use_fake_redis.lpush(worker.QUEUE_NAME, "j-dup-stale")

    result = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-1", "300"],
    )
    assert result is None
    assert read_queues(use_fake_redis)["processing"] == []
    assert read_queues(use_fake_redis)["jobs"] == []


# --------------------------------------------------
# RENEW_LEASE_SCRIPT
# --------------------------------------------------


def test_renew_lease_extends_expiry_and_sorted_set_atomically(
    use_fake_redis, monkeypatch
):
    clock = {"now": T0}
    monkeypatch.setattr(time, "time", lambda: clock["now"])
    old_lease = T0 + 300.0
    new_lease = T0 + 600.0
    seed_job(
        use_fake_redis,
        "j-renew",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=old_lease,
        updated_at=ISO_0,
        add_processing=True,
        lease_score=old_lease,
    )

    result = worker.redis_eval(
        worker.RENEW_LEASE_SCRIPT,
        keys=[worker.LEASES_QUEUE],
        args=["j-renew", "tok-1", "600"],
    )
    assert int(result) == 1

    job = read_job(use_fake_redis, "j-renew")
    assert job["status"] == "processing"
    assert job["worker_token"] == "tok-1"
    assert job["lease_expires_at"] == new_lease
    assert job["updated_at"] == ISO_0_US
    q = read_queues(use_fake_redis)
    assert q["leases"] == [("j-renew", new_lease)]
    assert q["processing"] == ["j-renew"]

    # Confirm recovery at the previous expiry boundary leaves the renewed lease intact.
    clock["now"] = old_lease
    rec = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3", "50"],
    )
    assert [int(x) for x in rec] == [0, 0, 0, 0]
    assert read_job(use_fake_redis, "j-renew")["status"] == "processing"
    assert_queueforge_invariants(use_fake_redis)


def test_renew_lease_missing_job_returns_zero_without_creating_lease(use_fake_redis):
    result = worker.redis_eval(
        worker.RENEW_LEASE_SCRIPT,
        keys=[worker.LEASES_QUEUE],
        args=["j-missing", "tok-1", "600"],
    )
    assert int(result) == 0
    assert read_job(use_fake_redis, "j-missing") is None
    assert read_queues(use_fake_redis)["leases"] == []


def test_renew_lease_wrong_token_rejected_without_mutation(use_fake_redis):
    old_lease = T0 + 300.0
    seed_job(
        use_fake_redis,
        "j-renew-stale",
        status="processing",
        attempts=1,
        worker_token="tok-current",
        lease_expires_at=old_lease,
        updated_at=ISO_0,
        add_processing=True,
        lease_score=old_lease,
    )

    result = worker.redis_eval(
        worker.RENEW_LEASE_SCRIPT,
        keys=[worker.LEASES_QUEUE],
        args=["j-renew-stale", "tok-stale", "900"],
    )
    assert int(result) == 0

    job = read_job(use_fake_redis, "j-renew-stale")
    assert job["worker_token"] == "tok-current"
    assert job["lease_expires_at"] == old_lease
    assert job["updated_at"] == ISO_0
    assert read_queues(use_fake_redis)["leases"] == [("j-renew-stale", old_lease)]


@pytest.mark.parametrize("bad_status", ["queued", "scheduled", "completed", "failed"])
def test_renew_lease_invalid_status_rejected_without_mutation(
    use_fake_redis, bad_status
):
    old_lease = T0 + 300.0
    seed_job(
        use_fake_redis,
        f"j-renew-{bad_status}",
        status=bad_status,
        worker_token="tok-1",
        lease_expires_at=old_lease,
        updated_at=ISO_0,
    )

    result = worker.redis_eval(
        worker.RENEW_LEASE_SCRIPT,
        keys=[worker.LEASES_QUEUE],
        args=[f"j-renew-{bad_status}", "tok-1", "900"],
    )
    assert int(result) == 0

    job = read_job(use_fake_redis, f"j-renew-{bad_status}")
    assert job["status"] == bad_status
    assert job["lease_expires_at"] == old_lease
    assert job["updated_at"] == ISO_0
    assert read_queues(use_fake_redis)["leases"] == []


@pytest.mark.parametrize(
    "bad_duration",
    ["0", "-5", "invalid", "nan", "inf", "100"],
)
def test_renew_lease_rejects_invalid_or_shortened_expiry(
    use_fake_redis, monkeypatch, bad_duration
):
    monkeypatch.setattr(time, "time", lambda: T0)
    old_lease = T0 + 300.0
    seed_job(
        use_fake_redis,
        "j-renew-bad-exp",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=old_lease,
        updated_at=ISO_0,
        add_processing=True,
        lease_score=old_lease,
    )

    result = worker.redis_eval(
        worker.RENEW_LEASE_SCRIPT,
        keys=[worker.LEASES_QUEUE],
        args=["j-renew-bad-exp", "tok-1", bad_duration],
    )
    assert int(result) == 2

    job = read_job(use_fake_redis, "j-renew-bad-exp")
    assert job["lease_expires_at"] == old_lease
    assert job["updated_at"] == ISO_0
    assert read_queues(use_fake_redis)["leases"] == [("j-renew-bad-exp", old_lease)]


@pytest.mark.parametrize("bad_duration", ["invalid", "100"])
def test_renew_lease_wrong_token_returns_zero_even_with_invalid_or_shortened_expiry(
    use_fake_redis, monkeypatch, bad_duration
):
    monkeypatch.setattr(time, "time", lambda: T0)
    old_lease = T0 + 300.0
    seed_job(
        use_fake_redis,
        "j-renew-stale-bad-exp",
        status="processing",
        attempts=1,
        worker_token="tok-current",
        lease_expires_at=old_lease,
        updated_at=ISO_0,
        add_processing=True,
        lease_score=old_lease,
    )

    result = worker.redis_eval(
        worker.RENEW_LEASE_SCRIPT,
        keys=[worker.LEASES_QUEUE],
        args=["j-renew-stale-bad-exp", "tok-stale", bad_duration],
    )
    assert int(result) == 0

    job = read_job(use_fake_redis, "j-renew-stale-bad-exp")
    assert job["worker_token"] == "tok-current"
    assert job["lease_expires_at"] == old_lease
    assert job["updated_at"] == ISO_0
    assert read_queues(use_fake_redis)["leases"] == [
        ("j-renew-stale-bad-exp", old_lease)
    ]


def test_renew_lease_sets_updated_at_from_redis_time_and_ignores_extra_arg(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)
    old_lease = T0 + 300.0
    new_lease = T0 + 600.0
    seed_job(
        use_fake_redis,
        "j-renew-redis-ts",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=old_lease,
        updated_at="2020-01-01T00:00:00.000000+00:00",
        add_processing=True,
        lease_score=old_lease,
    )

    result = worker.redis_eval(
        worker.RENEW_LEASE_SCRIPT,
        keys=[worker.LEASES_QUEUE],
        args=["j-renew-redis-ts", "tok-1", "600", "2099-01-01T00:00:00+00:00"],
    )
    assert int(result) == 1

    job = read_job(use_fake_redis, "j-renew-redis-ts")
    assert job["lease_expires_at"] == new_lease
    assert job["updated_at"] == ISO_0_US
    assert read_queues(use_fake_redis)["leases"] == [("j-renew-redis-ts", new_lease)]
    assert_queueforge_invariants(use_fake_redis)


# --------------------------------------------------
# REDIS TIME CLOCK-SKEW, PRECISION & SINGLE-READ CHECKS
# --------------------------------------------------


@pytest.mark.parametrize("bad_duration", ["0", "-10", "invalid", "nan", "inf"])
def test_claim_rejects_invalid_lease_duration_without_popping_job(
    use_fake_redis, bad_duration
):
    seed_job(use_fake_redis, "j-bad-dur", status="queued", enqueue=True)
    with pytest.raises(Exception, match="Invalid lease duration"):
        worker.redis_eval(
            worker.CLAIM_SCRIPT,
            keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
            args=["tok-1", bad_duration],
        )

    assert read_job(use_fake_redis, "j-bad-dur")["status"] == "queued"
    q = read_queues(use_fake_redis)
    assert q["jobs"] == ["j-bad-dur"]
    assert q["processing"] == []
    assert q["leases"] == []


def test_claim_and_renew_ignore_skewed_worker_clock(use_fake_redis, monkeypatch):
    from datetime import datetime, timezone

    # Skew worker's own datetime 10 years into the past.
    class SkewedPastDateTime:
        @staticmethod
        def now(tz=None):
            return datetime(2013, 1, 1, tzinfo=tz or timezone.utc)

    monkeypatch.setattr(worker, "datetime", SkewedPastDateTime)
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(use_fake_redis, "j-skew", status="queued", enqueue=True)

    claimed = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-skew", "300"],
    )
    job = json.loads(claimed[1])
    assert job["started_at"] == ISO_0_US
    assert job["last_started_at"] == ISO_0_US
    assert job["updated_at"] == ISO_0_US
    assert job["lease_expires_at"] == T0 + 300.0

    # Renew with worker clock still skewed 10 years in the past.
    assert worker.renew_job_lease("j-skew", "tok-skew", lease_seconds=600) == 1
    renewed = read_job(use_fake_redis, "j-skew")
    assert renewed["lease_expires_at"] == T0 + 600.0
    assert renewed["updated_at"] == ISO_0_US
    assert read_queues(use_fake_redis)["leases"] == [("j-skew", T0 + 600.0)]


def test_recover_ignores_skewed_worker_clock(use_fake_redis, monkeypatch):
    from datetime import datetime, timezone

    # Skew worker clock 10 years into the future.
    class SkewedFutureDateTime:
        @staticmethod
        def now(tz=None):
            return datetime(2036, 1, 1, tzinfo=tz or timezone.utc)

    monkeypatch.setattr(worker, "datetime", SkewedFutureDateTime)
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-skew-active",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300.0,
        add_processing=True,
        lease_score=T0 + 300.0,
    )

    assert worker.recover_expired_jobs() == (0, 0, 0)
    assert read_job(use_fake_redis, "j-skew-active")["status"] == "processing"


def test_recover_exact_microsecond_expiry_boundary(use_fake_redis, monkeypatch):
    exact_now = 1798640734.780058
    monkeypatch.setattr(time, "time", lambda: exact_now)
    seed_job(
        use_fake_redis,
        "j-due-us",
        status="processing",
        attempts=1,
        worker_token="tok-due",
        lease_expires_at=exact_now,
        add_processing=True,
        lease_score=exact_now,
    )
    seed_job(
        use_fake_redis,
        "j-plus-1us",
        status="processing",
        attempts=1,
        worker_token="tok-future",
        lease_expires_at=exact_now + 0.000001,
        add_processing=True,
        lease_score=exact_now + 0.000001,
    )

    res = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3", "50"],
    )
    assert [int(x) for x in res] == [1, 0, 0, 0]
    assert read_job(use_fake_redis, "j-due-us")["status"] == "queued"
    assert read_job(use_fake_redis, "j-plus-1us")["status"] == "processing"


def test_renew_lease_backward_redis_clock_returns_2_without_mutation(
    use_fake_redis, monkeypatch
):
    clock = {"now": T0}
    monkeypatch.setattr(time, "time", lambda: clock["now"])
    seed_job(use_fake_redis, "j-back-redis", status="queued", enqueue=True)

    worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-1", "300"],
    )
    initial_lease = T0 + 300.0

    clock["now"] = T0 - 60.0
    code = worker.renew_job_lease("j-back-redis", "tok-1", lease_seconds=300)
    assert code == 2

    unchanged = read_job(use_fake_redis, "j-back-redis")
    assert unchanged["lease_expires_at"] == initial_lease
    assert unchanged["updated_at"] == ISO_0_US
    assert read_queues(use_fake_redis)["leases"] == [("j-back-redis", initial_lease)]


def test_lease_scripts_read_redis_time_exactly_once_per_call(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)

    def _wrap_counting(script):
        return (
            "local __time_calls = 0\n"
            "local __orig_call = redis.call\n"
            "redis.call = function(cmd, ...)\n"
            "    if type(cmd) == 'string' and string.upper(cmd) == 'TIME' then\n"
            "        __time_calls = __time_calls + 1\n"
            "    end\n"
            "    return __orig_call(cmd, ...)\n"
            "end\n"
            + script.replace(
                "return {job_id, updated}",
                "return {job_id, updated, __time_calls}",
            )
            .replace("return 1", "return {1, __time_calls}")
            .replace(
                "return {recovered, dead_lettered, cleaned, has_more}",
                "return {recovered, dead_lettered, cleaned, has_more, __time_calls}",
            )
        )

    seed_job(use_fake_redis, "j-once", status="queued", enqueue=True)
    claim_res = worker.redis_eval(
        _wrap_counting(worker.CLAIM_SCRIPT),
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-1", "300"],
    )
    assert claim_res[2] == 1

    renew_res = worker.redis_eval(
        _wrap_counting(worker.RENEW_LEASE_SCRIPT),
        keys=[worker.LEASES_QUEUE],
        args=["j-once", "tok-1", "600"],
    )
    assert renew_res == [1, 1]

    recover_res = worker.redis_eval(
        _wrap_counting(worker.RECOVER_SCRIPT),
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3", "50"],
    )
    assert recover_res[4] == 1


# --------------------------------------------------
# Rank #7 Step 4: Scheduling & Retry Redis TIME Tests
# --------------------------------------------------


def test_promote_ignores_skewed_worker_clock(use_fake_redis, monkeypatch):
    from datetime import datetime, timezone

    class _SkewedDateTime:
        @staticmethod
        def now(tz=None):
            # Worker clock is 10 years ahead of Redis TIME.
            return datetime.fromtimestamp(T0 + 315_360_000, tz=tz or timezone.utc)

    monkeypatch.setattr(worker, "datetime", _SkewedDateTime)
    monkeypatch.setattr(time, "time", lambda: T0)

    seed_job(
        use_fake_redis,
        "j-skew-future",
        status="scheduled",
        updated_at=ISO_0,
        schedule_score=T0 + 10.0,
    )
    seed_job(
        use_fake_redis,
        "j-skew-due",
        status="scheduled",
        updated_at=ISO_0,
        schedule_score=T0 - 1.0,
    )

    promoted, cleaned = worker.promote_due_jobs()
    assert (promoted, cleaned) == (1, 0)

    due_job = read_job(use_fake_redis, "j-skew-due")
    assert due_job["status"] == "queued"
    assert due_job["updated_at"] == ISO_0_US

    future_job = read_job(use_fake_redis, "j-skew-future")
    assert future_job["status"] == "scheduled"
    assert future_job["updated_at"] == ISO_0
    assert read_queues(use_fake_redis)["scheduled"] == [("j-skew-future", T0 + 10.0)]


def test_promote_exact_microsecond_boundary(use_fake_redis, monkeypatch):
    boundary = 1798640734.780058
    monkeypatch.setattr(time, "time", lambda: boundary)

    seed_job(
        use_fake_redis,
        "j-us-due",
        status="scheduled",
        schedule_score=boundary,
    )
    seed_job(
        use_fake_redis,
        "j-us-late",
        status="scheduled",
        schedule_score=boundary + 0.000001,
    )

    result = worker.redis_eval(
        worker.PROMOTE_SCRIPT,
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    assert [int(x) for x in result] == [1, 0, 0]
    assert read_job(use_fake_redis, "j-us-due")["status"] == "queued"
    assert read_job(use_fake_redis, "j-us-late")["status"] == "scheduled"
    q = read_queues(use_fake_redis)
    assert q["jobs"] == ["j-us-due"]
    assert q["scheduled"] == [("j-us-late", boundary + 0.000001)]


def test_fail_delayed_retry_ignores_skewed_worker_clock(use_fake_redis, monkeypatch):
    from datetime import datetime, timezone

    class _SkewedDateTime:
        @staticmethod
        def now(tz=None):
            # Worker clock is 10 years behind Redis TIME.
            return datetime.fromtimestamp(T0 - 315_360_000, tz=tz or timezone.utc)

    monkeypatch.setattr(worker, "datetime", _SkewedDateTime)
    monkeypatch.setattr(worker.random, "uniform", lambda _a, _b: 0.0)
    monkeypatch.setattr(time, "time", lambda: T0)

    seed_job(
        use_fake_redis,
        "j-fail-skew",
        task_name="process_file",
        payload={},  # triggers ValueError -> retryable failure
        status="queued",
        enqueue=True,
    )

    assert worker.process_next_job() is True

    expected_retry = T0 + worker.RETRY_BASE_DELAY_SECONDS
    job = read_job(use_fake_redis, "j-fail-skew")
    assert job["status"] == "scheduled"
    assert job["updated_at"] == ISO_0_US
    assert job["next_retry_at"] == expected_retry
    assert job["attempt_history"][0]["outcome"] == "retry_scheduled"
    assert job["attempt_history"][0]["ended_at"] == ISO_0_US
    assert job["attempt_history"][0]["retry_at"] == expected_retry
    assert read_queues(use_fake_redis)["scheduled"] == [("j-fail-skew", expected_retry)]
    assert_queueforge_invariants(use_fake_redis)


def test_fail_permanent_failure_uses_redis_time_and_skips_schedule(
    use_fake_redis, monkeypatch
):
    from datetime import datetime, timezone

    class _SkewedDateTime:
        @staticmethod
        def now(tz=None):
            return datetime.fromtimestamp(T0 + 315_360_000, tz=tz or timezone.utc)

    def _raise_permanent(_job):
        raise worker.PermanentJobError("bad payload")

    monkeypatch.setattr(worker, "datetime", _SkewedDateTime)
    monkeypatch.setattr(worker, "execute_job", _raise_permanent)
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)

    seed_job(
        use_fake_redis,
        "j-perm-skew",
        task_name="process_file",
        payload={"filename": "bad.pdf"},
        status="queued",
        enqueue=True,
    )

    assert worker.process_next_job() is True

    job = read_job(use_fake_redis, "j-perm-skew")
    assert job["status"] == "failed"
    assert job["dead_letter"] is True
    assert job["failed_at"] == ISO_1_US
    assert job["updated_at"] == ISO_1_US
    assert "next_retry_at" not in job
    assert job["attempt_history"][0]["outcome"] == "dead_lettered"
    assert job["attempt_history"][0]["ended_at"] == ISO_1_US
    q = read_queues(use_fake_redis)
    assert q["dead"] == ["j-perm-skew"]
    assert q["scheduled"] == []
    assert q["jobs"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_fail_extreme_delay_overflow_falls_back_to_immediate_retry(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-overflow",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )

    result = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=["j-overflow", "tok-1", "huge delay", "3", "1e309"],
    )
    assert int(result) == 1

    job = read_job(use_fake_redis, "j-overflow")
    assert job["status"] == "queued"
    assert "next_retry_at" not in job
    assert job["attempt_history"][0]["outcome"] == "retry_queued"
    q = read_queues(use_fake_redis)
    assert q["jobs"] == ["j-overflow"]
    assert q["scheduled"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_promote_and_fail_read_redis_time_exactly_once_per_call(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)

    def _wrap_counting(script):
        return (
            "local __time_calls = 0\n"
            "local __orig_call = redis.call\n"
            "redis.call = function(cmd, ...)\n"
            "    if type(cmd) == 'string' and string.upper(cmd) == 'TIME' then\n"
            "        __time_calls = __time_calls + 1\n"
            "    end\n"
            "    return __orig_call(cmd, ...)\n"
            "end\n"
            + script.replace(
                "return {promoted, cleaned, has_more}",
                "return {promoted, cleaned, has_more, __time_calls}",
            )
            .replace("return 0", "return {0, __time_calls}")
            .replace("return 1", "return {1, __time_calls}")
            .replace("return 2", "return {2, __time_calls}")
        )

    seed_job(use_fake_redis, "j-p-once", status="scheduled", schedule_score=T0 - 1)
    promote_res = worker.redis_eval(
        _wrap_counting(worker.PROMOTE_SCRIPT),
        keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
        args=["50"],
    )
    assert [int(x) for x in promote_res] == [1, 0, 0, 1]

    seed_job(
        use_fake_redis,
        "j-f-once",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    stale_res = worker.redis_eval(
        _wrap_counting(worker.FAIL_SCRIPT),
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=["j-f-once", "tok-stale", "err", "3", "10"],
    )
    assert [int(x) for x in stale_res] == [0, 0]

    retry_res = worker.redis_eval(
        _wrap_counting(worker.FAIL_SCRIPT),
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=["j-f-once", "tok-1", "err", "3", "10"],
    )
    assert [int(x) for x in retry_res] == [1, 1]

    seed_job(
        use_fake_redis,
        "j-f-dlq-once",
        status="processing",
        attempts=3,
        worker_token="tok-3",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )
    dlq_res = worker.redis_eval(
        _wrap_counting(worker.FAIL_SCRIPT),
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
            worker.SCHEDULED_QUEUE,
        ],
        args=["j-f-dlq-once", "tok-3", "fatal", "3", "10"],
    )
    assert [int(x) for x in dlq_res] == [2, 1]


# --------------------------------------------------
# Rank #7 Step 5: COMPLETE_SCRIPT Redis TIME Tests
# --------------------------------------------------


def test_complete_ignores_skewed_worker_clock(use_fake_redis, monkeypatch):
    from datetime import datetime, timezone

    class _SkewedDateTime:
        @staticmethod
        def now(tz=None):
            # Worker clock is 10 years ahead of Redis TIME.
            return datetime.fromtimestamp(T0 + 315_360_000, tz=tz or timezone.utc)

    monkeypatch.setattr(worker, "datetime", _SkewedDateTime)
    monkeypatch.setattr(
        worker, "current_timestamp", lambda: "2099-12-31T23:59:59.000000+00:00"
    )
    monkeypatch.setattr(time, "time", lambda: T0 + 100.0)

    seed_job(
        use_fake_redis,
        "j-comp-skew",
        task_name="process_file",
        payload={"filename": "report.pdf"},
        status="queued",
        enqueue=True,
    )

    assert worker.process_next_job() is True

    job = read_job(use_fake_redis, "j-comp-skew")
    assert job["status"] == "completed"
    assert job["result"]["filename"] == "report.pdf"
    assert job["completed_at"] == ISO_1_US
    assert job["updated_at"] == ISO_1_US
    assert read_queues(use_fake_redis)["processing"] == []
    assert read_queues(use_fake_redis)["leases"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_complete_formats_microsecond_utc_timestamp_and_ignores_extra_arg(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: 1_700_000_000.123456)
    expected_iso = "2023-11-14T22:13:20.123456+00:00"

    seed_job(
        use_fake_redis,
        "j-comp-us",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )

    result = worker.redis_eval(
        worker.COMPLETE_SCRIPT,
        keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=[
            "j-comp-us",
            "tok-1",
            json.dumps({"ok": True}),
            "1999-01-01T00:00:00+00:00",
        ],
    )
    assert int(result) == 1

    job = read_job(use_fake_redis, "j-comp-us")
    assert job["status"] == "completed"
    assert job["result"] == {"ok": True}
    assert job["completed_at"] == expected_iso
    assert job["updated_at"] == expected_iso
    assert len(job["completed_at"]) == 32
    assert job["completed_at"].endswith("+00:00")
    assert_queueforge_invariants(use_fake_redis)


def test_complete_reads_redis_time_exactly_once_and_skips_on_reject(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)

    def _wrap_counting(script):
        return (
            "local __time_calls = 0\n"
            "local __orig_call = redis.call\n"
            "redis.call = function(cmd, ...)\n"
            "    if type(cmd) == 'string' and string.upper(cmd) == 'TIME' then\n"
            "        __time_calls = __time_calls + 1\n"
            "    end\n"
            "    return __orig_call(cmd, ...)\n"
            "end\n"
            + script.replace("return 0", "return {0, __time_calls}").replace(
                "return 1", "return {1, __time_calls}"
            )
        )

    wrapped = _wrap_counting(worker.COMPLETE_SCRIPT)

    missing_res = worker.redis_eval(
        wrapped,
        keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["j-comp-missing", "tok-1", json.dumps({"ok": True})],
    )
    assert [int(x) for x in missing_res] == [0, 0]

    seed_job(
        use_fake_redis,
        "j-comp-once",
        status="processing",
        attempts=1,
        worker_token="tok-1",
        lease_expires_at=T0 + 300,
        add_processing=True,
        lease_score=T0 + 300,
    )

    stale_res = worker.redis_eval(
        wrapped,
        keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["j-comp-once", "tok-stale", json.dumps({"ok": False})],
    )
    assert [int(x) for x in stale_res] == [0, 0]

    ok_res = worker.redis_eval(
        wrapped,
        keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["j-comp-once", "tok-1", json.dumps({"ok": True})],
    )
    assert [int(x) for x in ok_res] == [1, 1]
    assert read_job(use_fake_redis, "j-comp-once")["completed_at"] == ISO_0_US
