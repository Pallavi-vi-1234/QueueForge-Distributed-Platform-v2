import json
import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

import main
from workers import worker
from tests.conftest import (
    assert_queueforge_invariants,
    read_job,
    read_queues,
    seed_job,
)

T0 = 1_700_000_000.0
ISO_0 = "2023-11-14T22:13:20+00:00"
ISO_1 = "2023-11-14T22:18:30+00:00"


def _make_fake_clock(monkeypatch, start_ts):
    clock = {"now": start_ts}
    real_datetime = datetime

    class FakeDateTime:
        @staticmethod
        def now(tz=None):
            return real_datetime.fromtimestamp(clock["now"], tz=tz)

    monkeypatch.setattr(worker, "datetime", FakeDateTime)
    monkeypatch.setattr(time, "time", lambda: clock["now"])
    return clock


def test_process_next_job_success_lifecycle(use_fake_redis):
    seed_job(
        use_fake_redis,
        "j-ok",
        task_name="process_file",
        payload={"filename": "report.pdf"},
        status="queued",
        enqueue=True,
    )

    found = worker.process_next_job()
    assert found is True
    assert worker.process_next_job() is False

    job = read_job(use_fake_redis, "j-ok")
    assert job["status"] == "completed"
    assert job["attempts"] == 1
    assert job["result"] == {
        "message": "File processing demo completed",
        "filename": "report.pdf",
    }
    assert "completed_at" in job
    assert "worker_token" not in job
    assert "lease_expires_at" not in job
    assert_queueforge_invariants(use_fake_redis)


def test_retry_and_exhaust_to_dlq_after_max_attempts(use_fake_redis, monkeypatch):
    clock = _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker.random, "uniform", lambda _a, _b: 0.0)
    seed_job(
        use_fake_redis,
        "j-bad",
        task_name="process_file",
        payload={},  # missing filename -> ValueError
        status="queued",
        enqueue=True,
    )

    # Attempt 1 -> scheduled with 5s backoff
    assert worker.process_next_job() is True
    j = read_job(use_fake_redis, "j-bad")
    assert j["status"] == "scheduled"
    assert j["attempts"] == 1
    assert j["error"] == "Filename is required"
    assert j["next_retry_at"] == pytest.approx(T0 + 5.0)
    assert worker.process_next_job() is False

    # Promote once due -> attempt 2 -> scheduled with 10s backoff
    clock["now"] = T0 + 5.0
    assert worker.promote_due_jobs() == (1, 0)
    assert worker.process_next_job() is True
    j = read_job(use_fake_redis, "j-bad")
    assert j["status"] == "scheduled"
    assert j["attempts"] == 2
    assert j["next_retry_at"] == pytest.approx(T0 + 15.0)
    assert worker.process_next_job() is False

    # Promote once due -> attempt 3 -> DLQ immediately
    clock["now"] = T0 + 15.0
    assert worker.promote_due_jobs() == (1, 0)
    assert worker.process_next_job() is True
    j = read_job(use_fake_redis, "j-bad")
    assert j["status"] == "failed"
    assert j["attempts"] == worker.MAX_ATTEMPTS
    assert j["dead_letter"] is True
    assert j["error"] == "Filename is required"
    assert "failed_at" in j
    assert "next_retry_at" not in j

    assert worker.process_next_job() is False
    q = read_queues(use_fake_redis)
    assert q["dead"] == ["j-bad"]
    assert q["scheduled"] == []
    assert q["jobs"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_transient_failure_then_retry_succeeds(use_fake_redis, monkeypatch):
    clock = _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker.random, "uniform", lambda _a, _b: 0.0)
    seed_job(
        use_fake_redis,
        "j-flaky",
        task_name="process_file",
        payload={"filename": "flaky.pdf"},
        status="queued",
        enqueue=True,
    )

    calls = {"count": 0}
    real_execute = worker.execute_job

    def flaky_execute(job):
        calls["count"] += 1
        if calls["count"] == 1:
            raise RuntimeError("temporary outage")
        return real_execute(job)

    monkeypatch.setattr(worker, "execute_job", flaky_execute)

    assert worker.process_next_job() is True
    j = read_job(use_fake_redis, "j-flaky")
    assert j["status"] == "scheduled"
    assert j["attempts"] == 1
    assert j["next_retry_at"] == pytest.approx(T0 + 5.0)
    assert worker.process_next_job() is False

    clock["now"] = T0 + 5.0
    assert worker.promote_due_jobs() == (1, 0)
    assert read_job(use_fake_redis, "j-flaky")["status"] == "queued"

    assert worker.process_next_job() is True
    job = read_job(use_fake_redis, "j-flaky")
    assert job["status"] == "completed"
    assert job["attempts"] == 2
    assert "error" not in job
    assert "failed_at" not in job
    assert_queueforge_invariants(use_fake_redis)


def test_crash_after_claim_recovers_after_lease_expiry(use_fake_redis, monkeypatch):
    clock = _make_fake_clock(monkeypatch, T0)
    seed_job(
        use_fake_redis,
        "j-crash",
        task_name="process_file",
        payload={"filename": "resume.pdf"},
        status="queued",
        enqueue=True,
    )

    # Worker A claims and crashes (never calls COMPLETE or FAIL).
    claimed = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-a", str(worker.LEASE_SECONDS)],
    )
    assert claimed[0] == "j-crash"

    # Before expiry: protected from recovery.
    clock["now"] = T0 + worker.LEASE_SECONDS - 1
    early = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=[str(worker.MAX_ATTEMPTS)],
    )
    assert [int(early[0]), int(early[1])] == [0, 0]

    # After expiry: recovered and processed by Worker B.
    clock["now"] = T0 + worker.LEASE_SECONDS + 1
    expired = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=[str(worker.MAX_ATTEMPTS)],
    )
    assert [int(expired[0]), int(expired[1])] == [1, 0]
    assert read_job(use_fake_redis, "j-crash")["status"] == "queued"

    assert worker.process_next_job() is True
    job = read_job(use_fake_redis, "j-crash")
    assert job["status"] == "completed"
    assert job["attempts"] == 2
    assert_queueforge_invariants(use_fake_redis)


def test_repeated_crash_loop_exhausts_to_dlq(use_fake_redis, monkeypatch):
    clock = _make_fake_clock(monkeypatch, T0)
    seed_job(use_fake_redis, "j-loop", status="queued", enqueue=True)

    for attempt in range(1, worker.MAX_ATTEMPTS + 1):
        claimed = worker.redis_eval(
            worker.CLAIM_SCRIPT,
            keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
            args=[f"tok-{attempt}", str(worker.LEASE_SECONDS)],
        )
        assert claimed[0] == "j-loop"
        clock["now"] += worker.LEASE_SECONDS + 1
        rec = worker.redis_eval(
            worker.RECOVER_SCRIPT,
            keys=[
                worker.LEASES_QUEUE,
                worker.PROCESSING_QUEUE,
                worker.QUEUE_NAME,
                worker.DLQ_NAME,
            ],
            args=[str(worker.MAX_ATTEMPTS)],
        )
        if attempt < worker.MAX_ATTEMPTS:
            assert [int(rec[0]), int(rec[1])] == [1, 0]
            assert read_job(use_fake_redis, "j-loop")["status"] == "queued"
        else:
            assert [int(rec[0]), int(rec[1])] == [0, 1]

    job = read_job(use_fake_redis, "j-loop")
    assert job["status"] == "failed"
    assert job["dead_letter"] is True
    assert job["attempts"] == worker.MAX_ATTEMPTS
    assert job["error"] == "Worker lease expired; maximum attempts reached"
    assert read_queues(use_fake_redis)["dead"] == ["j-loop"]
    assert_queueforge_invariants(use_fake_redis)


def test_crash_after_execution_before_complete_is_at_least_once(
    use_fake_redis, monkeypatch
):
    # Documents QueueForge's at-least-once delivery guarantee: if a worker
    # executes a job and crashes before recording COMPLETE_SCRIPT, recovery
    # causes the job to be executed again.
    clock = _make_fake_clock(monkeypatch, T0)
    seed_job(
        use_fake_redis,
        "j-atleast",
        task_name="process_file",
        payload={"filename": "side_effect.pdf"},
        status="queued",
        enqueue=True,
    )
    executions = []

    claimed_a = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-a", "10"],
    )
    executions.append(worker.execute_job(json.loads(claimed_a[1])))
    # Simulate crash before COMPLETE_SCRIPT is called.

    clock["now"] = T0 + 20.0
    rec = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=[str(worker.MAX_ATTEMPTS)],
    )
    assert [int(rec[0]), int(rec[1])] == [1, 0]

    claimed_b = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-b", "300"],
    )
    result_b = worker.execute_job(json.loads(claimed_b[1]))
    executions.append(result_b)

    assert int(
        worker.redis_eval(
            worker.COMPLETE_SCRIPT,
            keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
            args=["j-atleast", "tok-b", json.dumps(result_b)],
        )
    ) == 1

    assert len(executions) == 2
    assert read_job(use_fake_redis, "j-atleast")["status"] == "completed"
    assert read_job(use_fake_redis, "j-atleast")["attempts"] == 2
    assert_queueforge_invariants(use_fake_redis)


def test_mixed_failure_and_crash_exhaust_to_dlq(use_fake_redis, monkeypatch):
    clock = _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker.random, "uniform", lambda _a, _b: 0.0)
    seed_job(
        use_fake_redis,
        "j-mixed",
        task_name="process_file",
        payload={},
        status="queued",
        enqueue=True,
    )

    # Attempt 1: normal failure via process_next_job -> scheduled retry -> promote
    assert worker.process_next_job() is True
    j = read_job(use_fake_redis, "j-mixed")
    assert j["attempts"] == 1
    assert j["status"] == "scheduled"
    clock["now"] = j["next_retry_at"]
    assert worker.promote_due_jobs() == (1, 0)

    # Attempt 2: worker claims and crashes -> lease expires -> recovered
    worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-crash", "10"],
    )
    clock["now"] += 20.0
    rec = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=[str(worker.MAX_ATTEMPTS)],
    )
    assert [int(rec[0]), int(rec[1])] == [1, 0]
    assert read_job(use_fake_redis, "j-mixed")["attempts"] == 2

    # Attempt 3: normal failure -> DLQ
    assert worker.process_next_job() is True
    job = read_job(use_fake_redis, "j-mixed")
    assert job["status"] == "failed"
    assert job["dead_letter"] is True
    assert job["attempts"] == 3
    assert "next_retry_at" not in job
    assert read_queues(use_fake_redis)["dead"] == ["j-mixed"]
    assert_queueforge_invariants(use_fake_redis)


def test_api_to_worker_scheduled_job_end_to_end(use_fake_redis, monkeypatch):
    client = TestClient(main.app)
    future_time = datetime.now(timezone.utc) + timedelta(minutes=5)

    resp = client.post(
        "/jobs",
        json={
            "task_name": "process_file",
            "payload": {"filename": "scheduled_e2e.pdf"},
            "scheduled_at": future_time.isoformat(),
        },
    )
    assert resp.status_code == 200
    job_id = resp.json()["job_id"]

    # Not yet due -> stays scheduled.
    worker.promote_due_jobs()
    assert client.get(f"/jobs/{job_id}").json()["status"] == "scheduled"

    # Simulate Redis TIME advancing past scheduled_at.
    monkeypatch.setattr(
        time, "time", lambda: (future_time + timedelta(seconds=1)).timestamp()
    )
    promoted, cleaned = worker.promote_due_jobs()
    assert (promoted, cleaned) == (1, 0)
    assert client.get(f"/jobs/{job_id}").json()["status"] == "queued"

    # Worker processes job -> API and stats reflect completed state.
    assert worker.process_next_job() is True
    final_job = client.get(f"/jobs/{job_id}").json()
    assert final_job["status"] == "completed"
    assert final_job["result"]["filename"] == "scheduled_e2e.pdf"

    stats = client.get("/stats").json()
    assert stats["total"] == 1
    assert stats["completed"] == 1
    assert stats["queued"] == 0
    assert stats["scheduled"] == 0
    assert stats["processing"] == 0
    assert stats["failed"] == 0
    assert_queueforge_invariants(use_fake_redis)


@pytest.mark.parametrize(
    ("raw_return", "expected_log"),
    [
        (1, "Job completed: j-comp"),
        ("1", "Job completed: j-comp"),
        (0, "Job j-comp completion rejected: ownership changed"),
        ("0", "Job j-comp completion rejected: ownership changed"),
        (None, "Job j-comp completion rejected: ownership changed"),
    ],
)
def test_process_next_job_normalizes_complete_return_value(
    use_fake_redis, monkeypatch, caplog, raw_return, expected_log
):
    seed_job(
        use_fake_redis,
        "j-comp",
        task_name="process_file",
        payload={"filename": "ok.pdf"},
        status="queued",
        enqueue=True,
    )
    real_eval = worker.redis_eval

    def stub_eval(script, keys=None, args=None):
        if script is worker.COMPLETE_SCRIPT:
            return raw_return
        return real_eval(script, keys=keys, args=args)

    monkeypatch.setattr(worker, "redis_eval", stub_eval)

    with caplog.at_level(logging.INFO):
        assert worker.process_next_job() is True

    assert expected_log in caplog.text


@pytest.mark.parametrize(
    ("raw_return", "expected_log"),
    [
        (1, "Job j-fail failed. Retrying."),
        ("1", "Job j-fail failed. Retrying."),
        (2, "Job j-fail permanently failed. Moved to DLQ."),
        ("2", "Job j-fail permanently failed. Moved to DLQ."),
        (0, "Job j-fail failure update rejected: ownership changed"),
        ("0", "Job j-fail failure update rejected: ownership changed"),
        (None, "Job j-fail failure update rejected: ownership changed"),
    ],
)
def test_process_next_job_normalizes_fail_return_value(
    use_fake_redis, monkeypatch, caplog, raw_return, expected_log
):
    seed_job(
        use_fake_redis,
        "j-fail",
        task_name="process_file",
        payload={},  # triggers ValueError -> FAIL_SCRIPT
        status="queued",
        enqueue=True,
    )
    real_eval = worker.redis_eval

    def stub_eval(script, keys=None, args=None):
        if script is worker.FAIL_SCRIPT:
            return raw_return
        return real_eval(script, keys=keys, args=args)

    monkeypatch.setattr(worker, "redis_eval", stub_eval)

    with caplog.at_level(logging.INFO):
        assert worker.process_next_job() is True

    assert expected_log in caplog.text


def test_next_recovery_delay_stays_within_jitter_bounds(monkeypatch):
    base = worker.RECOVERY_INTERVAL_SECONDS
    ratio = worker.RECOVERY_JITTER_RATIO
    spread = base * ratio
    min_expected = max(0.0, base - spread)
    max_expected = max(0.0, base + spread)

    seen_ranges = []

    def make_stub(offset_fn):
        def stub_uniform(a, b):
            seen_ranges.append((a, b))
            return offset_fn(a, b)

        return stub_uniform

    # Lower bound, midpoint, and upper bound checked deterministically.
    for offset_fn, expected in [
        (lambda a, _b: a, min_expected),
        (lambda _a, _b: 0.0, max(0.0, base)),
        (lambda _a, b: b, max_expected),
    ]:
        monkeypatch.setattr(worker.random, "uniform", make_stub(offset_fn))
        delay = worker.next_recovery_delay()
        assert delay == pytest.approx(expected)
        assert min_expected <= delay <= max_expected

    assert all(
        a == pytest.approx(-spread) and b == pytest.approx(spread)
        for a, b in seen_ranges
    )


def test_recover_expired_jobs_respects_max_batches(use_fake_redis, monkeypatch):
    monkeypatch.setattr(worker, "shutdown_requested", False)
    batch_size = worker.RECOVERY_BATCH_SIZE
    max_batches = worker.MAX_RECOVERY_BATCHES_PER_TICK
    expected_processed = batch_size * max_batches
    extra_remaining = 25
    total_jobs = expected_processed + extra_remaining

    for i in range(total_jobs):
        seed_job(
            use_fake_redis,
            f"j-rcap-{i}",
            status="processing",
            attempts=1 if i % 2 == 0 else worker.MAX_ATTEMPTS,
            worker_token=f"tok-{i}",
            lease_expires_at=T0 - (total_jobs - i),
            add_processing=True,
            lease_score=T0 - (total_jobs - i),
        )

    eval_batch_args = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        if script is worker.RECOVER_SCRIPT:
            eval_batch_args.append(args[1])
        return real_eval(script, keys=keys, args=args)

    monkeypatch.setattr(worker, "redis_eval", spy_eval)

    recovered, dead_lettered, cleaned = worker.recover_expired_jobs()

    assert len(eval_batch_args) == max_batches
    assert eval_batch_args == [str(batch_size)] * max_batches
    assert recovered + dead_lettered + cleaned == expected_processed
    assert cleaned == 0

    q = read_queues(use_fake_redis)
    assert len(q["jobs"]) == recovered
    assert len(q["dead"]) == dead_lettered
    assert len(q["leases"]) == extra_remaining
    assert len(q["processing"]) == extra_remaining
    assert_queueforge_invariants(use_fake_redis)


def test_promote_due_jobs_respects_max_batches(use_fake_redis, monkeypatch):
    monkeypatch.setattr(worker, "shutdown_requested", False)
    batch_size = worker.PROMOTE_BATCH_SIZE
    max_batches = worker.MAX_PROMOTE_BATCHES_PER_TICK
    expected_promoted = batch_size * max_batches
    extra_due = 25
    total_due = expected_promoted + extra_due
    future_count = 3
    now = datetime.now(timezone.utc).timestamp()

    due_ids = []
    for i in range(total_due):
        job_id = f"j-pcap-{i}"
        due_ids.append(job_id)
        seed_job(
            use_fake_redis,
            job_id,
            status="scheduled",
            schedule_score=now - (total_due - i),
        )

    future_ids = []
    for i in range(future_count):
        job_id = f"j-pfuture-{i}"
        future_ids.append(job_id)
        seed_job(
            use_fake_redis,
            job_id,
            status="scheduled",
            schedule_score=now + 3600 + i,
        )

    eval_batch_args = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        if script is worker.PROMOTE_SCRIPT:
            eval_batch_args.append(args[0])
        return real_eval(script, keys=keys, args=args)

    monkeypatch.setattr(worker, "redis_eval", spy_eval)

    promoted, cleaned = worker.promote_due_jobs()

    assert len(eval_batch_args) == max_batches
    assert eval_batch_args == [str(batch_size)] * max_batches
    assert promoted == expected_promoted
    assert cleaned == 0

    q = read_queues(use_fake_redis)
    queued_ids = set(q["jobs"])
    scheduled_ids = {job_id for job_id, _score in q["scheduled"]}

    expected_queued = set(due_ids[:expected_promoted])
    expected_remaining_due = set(due_ids[expected_promoted:])
    future_id_set = set(future_ids)

    assert len(q["jobs"]) == expected_promoted
    assert queued_ids == expected_queued
    assert len(q["scheduled"]) == extra_due + future_count
    assert scheduled_ids == expected_remaining_due | future_id_set
    assert future_id_set.isdisjoint(queued_ids)

    for job_id in expected_remaining_due | future_id_set:
        assert read_job(use_fake_redis, job_id)["status"] == "scheduled"
    for job_id in expected_queued:
        assert read_job(use_fake_redis, job_id)["status"] == "queued"

    assert_queueforge_invariants(use_fake_redis)


def test_recover_expired_jobs_stops_on_shutdown(use_fake_redis, monkeypatch):
    monkeypatch.setattr(worker, "shutdown_requested", False)
    batch_size = worker.RECOVERY_BATCH_SIZE
    extra_remaining = batch_size + 15
    total_jobs = batch_size + extra_remaining

    job_ids = []
    for i in range(total_jobs):
        job_id = f"j-rstop-{i}"
        job_ids.append(job_id)
        seed_job(
            use_fake_redis,
            job_id,
            status="processing",
            attempts=1 if i % 2 == 0 else worker.MAX_ATTEMPTS,
            worker_token=f"tok-{i}",
            lease_expires_at=T0 - (total_jobs - i),
            add_processing=True,
            lease_score=T0 - (total_jobs - i),
        )

    batch_calls = 0
    batch_results = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        nonlocal batch_calls
        result = real_eval(script, keys=keys, args=args)
        if script is worker.RECOVER_SCRIPT:
            batch_calls += 1
            batch_results.append([int(x) for x in result])
            if batch_calls == 1:
                monkeypatch.setattr(worker, "shutdown_requested", True)
        return result

    monkeypatch.setattr(worker, "redis_eval", spy_eval)

    recovered, dead_lettered, cleaned = worker.recover_expired_jobs()

    assert batch_calls == 1
    first_recovered, first_dead, first_cleaned, first_has_more = batch_results[0]
    assert first_has_more == 1
    assert recovered == first_recovered
    assert dead_lettered == first_dead
    assert cleaned == first_cleaned == 0
    assert recovered + dead_lettered == batch_size

    q = read_queues(use_fake_redis)
    remaining_ids = set(job_ids[batch_size:])
    lease_ids = {job_id for job_id, _score in q["leases"]}
    processing_ids = set(q["processing"])

    assert len(q["jobs"]) == recovered
    assert len(q["dead"]) == dead_lettered
    assert len(q["leases"]) == extra_remaining
    assert len(q["processing"]) == extra_remaining
    assert lease_ids == remaining_ids
    assert processing_ids == remaining_ids
    assert set(q["jobs"]) | set(q["dead"]) | processing_ids == set(job_ids)

    for job_id in remaining_ids:
        job = read_job(use_fake_redis, job_id)
        assert job["status"] == "processing"
        assert job.get("worker_token")

    assert_queueforge_invariants(use_fake_redis)


def test_start_worker_throttles_recovery_using_jittered_interval(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(worker, "shutdown_requested", False)

    base = worker.RECOVERY_INTERVAL_SECONDS
    spread = base * worker.RECOVERY_JITTER_RATIO
    offset_early = -spread * 0.5
    offset_late = spread * 0.75
    offsets = iter([offset_early, offset_late, 0.0])

    delay_first = max(0.0, base + offset_early)
    delay_second = max(0.0, base + offset_late)
    t_start = 100.0
    t_first_deadline = t_start + delay_first
    t_second_deadline = t_first_deadline + delay_second

    # Advance across mid-interval, just-before-deadline, and exact-deadline points.
    next_times = iter([
        t_start + delay_first * 0.5,
        t_first_deadline - 0.01,
        t_first_deadline,
        t_second_deadline - 0.1,
        t_second_deadline,
    ])
    clock = {"now": t_start}
    events = []
    sleep_calls = []
    uniform_ranges = []
    recorded_delays = []
    signal_registrations = []

    def fake_monotonic():
        return clock["now"]

    def fake_sleep(seconds):
        sleep_calls.append(seconds)

    def fake_uniform(a, b):
        uniform_ranges.append((a, b))
        return next(offsets)

    real_next_recovery_delay = worker.next_recovery_delay

    def spy_next_recovery_delay(*args, **kwargs):
        delay = real_next_recovery_delay(*args, **kwargs)
        recorded_delays.append(delay)
        return delay

    def fake_recover():
        events.append(("recover", clock["now"]))
        return (0, 0, 0)

    def fake_promote():
        events.append(("promote", clock["now"]))
        return (0, 0)

    def fake_process():
        events.append(("process", clock["now"]))
        process_count = sum(1 for name, _ in events if name == "process")
        if process_count > 10:
            raise RuntimeError("start_worker() failed to stop on shutdown")
        try:
            clock["now"] = next(next_times)
            return True
        except StopIteration:
            monkeypatch.setattr(worker, "shutdown_requested", True)
            return False

    monkeypatch.setattr(
        worker,
        "signal",
        SimpleNamespace(
            SIGINT=worker.signal.SIGINT,
            SIGTERM=worker.signal.SIGTERM,
            signal=lambda sig, handler: signal_registrations.append((sig, handler)),
        ),
    )
    monkeypatch.setattr(
        worker,
        "time",
        SimpleNamespace(monotonic=fake_monotonic, sleep=fake_sleep),
    )
    monkeypatch.setattr(worker, "random", SimpleNamespace(uniform=fake_uniform))
    monkeypatch.setattr(worker, "next_recovery_delay", spy_next_recovery_delay)
    monkeypatch.setattr(worker, "recover_expired_jobs", fake_recover)
    monkeypatch.setattr(worker, "promote_due_jobs", fake_promote)
    monkeypatch.setattr(worker, "process_next_job", fake_process)

    worker.start_worker()

    recover_times = [ts for name, ts in events if name == "recover"]
    promote_times = [ts for name, ts in events if name == "promote"]
    process_times = [ts for name, ts in events if name == "process"]
    expected_poll_times = [
        t_start,
        t_start + delay_first * 0.5,
        t_first_deadline - 0.01,
        t_first_deadline,
        t_second_deadline - 0.1,
        t_second_deadline,
    ]

    # Recovery runs immediately on startup before any polling.
    assert events[0] == ("recover", t_start)
    # Subsequent recovery calls obey the exact jittered deadlines.
    assert recover_times == pytest.approx([t_start, t_first_deadline, t_second_deadline])
    assert recorded_delays == pytest.approx([delay_first, delay_second, max(0.0, base)])
    assert all(
        a == pytest.approx(-spread) and b == pytest.approx(spread)
        for a, b in uniform_ranges
    )
    assert len(uniform_ranges) == 3
    # Normal promotion and job polling continue on every iteration while throttled.
    assert promote_times == pytest.approx(expected_poll_times)
    assert process_times == pytest.approx(expected_poll_times)
    assert sleep_calls == []
    assert [sig for sig, _ in signal_registrations] == [
        worker.signal.SIGINT,
        worker.signal.SIGTERM,
    ]


def test_next_retry_delay_exponential_growth_and_cap(monkeypatch):
    monkeypatch.setattr(worker.random, "uniform", lambda _a, _b: 0.0)

    assert worker.RETRY_BASE_DELAY_SECONDS == 5.0
    assert worker.RETRY_MAX_DELAY_SECONDS == 300.0
    assert worker.RETRY_JITTER_RATIO == 0.2

    assert worker.next_retry_delay(1) == pytest.approx(5.0)
    assert worker.next_retry_delay(2) == pytest.approx(10.0)
    assert worker.next_retry_delay(3) == pytest.approx(20.0)
    assert worker.next_retry_delay(4) == pytest.approx(40.0)
    assert worker.next_retry_delay(5) == pytest.approx(80.0)
    assert worker.next_retry_delay(6) == pytest.approx(160.0)
    assert worker.next_retry_delay(7) == pytest.approx(300.0)
    assert worker.next_retry_delay(20) == pytest.approx(300.0)
    assert worker.next_retry_delay(10_000) == pytest.approx(300.0)


@pytest.mark.parametrize(
    ("attempt", "exp_delay"),
    [
        (1, 5.0),
        (2, 10.0),
        (3, 20.0),
        (7, 300.0),
    ],
)
def test_next_retry_delay_jitter_bounds(monkeypatch, attempt, exp_delay):
    spread = exp_delay * worker.RETRY_JITTER_RATIO
    min_expected = max(0.0, exp_delay - spread)
    max_expected = min(worker.RETRY_MAX_DELAY_SECONDS, exp_delay + spread)
    seen_ranges = []

    def make_stub(offset_fn):
        def stub_uniform(a, b):
            seen_ranges.append((a, b))
            return offset_fn(a, b)

        return stub_uniform

    for offset_fn, expected in [
        (lambda a, _b: a, min_expected),
        (lambda _a, _b: 0.0, min(worker.RETRY_MAX_DELAY_SECONDS, exp_delay)),
        (lambda _a, b: b, max_expected),
    ]:
        monkeypatch.setattr(worker.random, "uniform", make_stub(offset_fn))
        delay = worker.next_retry_delay(attempt)
        assert delay == pytest.approx(expected)
        assert 0.0 <= delay <= worker.RETRY_MAX_DELAY_SECONDS

    assert all(
        a == pytest.approx(-spread) and b == pytest.approx(spread)
        for a, b in seen_ranges
    )

    # Even with excessive jitter, delay stays clamped within [0.0, max_delay].
    monkeypatch.setattr(worker.random, "uniform", lambda a, _b: a)
    assert worker.next_retry_delay(attempt, jitter_ratio=2.0) == 0.0
    monkeypatch.setattr(worker.random, "uniform", lambda _a, b: b)
    assert (
        worker.next_retry_delay(attempt, jitter_ratio=2.0)
        <= worker.RETRY_MAX_DELAY_SECONDS
    )


@pytest.mark.parametrize("bad_attempt", [0, -1, -10, None, "invalid"])
def test_next_retry_delay_invalid_or_zero_attempt_defaults_to_first(
    monkeypatch, bad_attempt
):
    monkeypatch.setattr(worker.random, "uniform", lambda _a, _b: 0.0)
    assert worker.next_retry_delay(bad_attempt) == pytest.approx(
        worker.RETRY_BASE_DELAY_SECONDS
    )


def test_process_next_job_schedules_delayed_retry_with_increasing_backoff(
    use_fake_redis, monkeypatch
):
    clock = _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker.random, "uniform", lambda _a, _b: 0.0)
    seed_job(
        use_fake_redis,
        "j-backoff",
        task_name="process_file",
        payload={},  # missing filename -> ValueError
        status="queued",
        enqueue=True,
    )

    # First failure schedules attempt-1 backoff (5s) and stays out of QUEUE_NAME.
    assert worker.process_next_job() is True
    first_deadline = T0 + 5.0
    job1 = read_job(use_fake_redis, "j-backoff")
    assert job1["status"] == "scheduled"
    assert job1["attempts"] == 1
    assert job1["next_retry_at"] == pytest.approx(first_deadline)
    q = read_queues(use_fake_redis)
    assert q["jobs"] == []
    assert q["scheduled"] == [("j-backoff", pytest.approx(first_deadline))]

    # Still unavailable before the deadline.
    clock["now"] = first_deadline - 0.01
    assert worker.promote_due_jobs() == (0, 0)
    assert worker.process_next_job() is False

    # Available exactly at the deadline; second failure uses longer backoff (10s).
    clock["now"] = first_deadline
    assert worker.promote_due_jobs() == (1, 0)
    assert worker.process_next_job() is True
    second_deadline = first_deadline + 10.0
    job2 = read_job(use_fake_redis, "j-backoff")
    assert job2["status"] == "scheduled"
    assert job2["attempts"] == 2
    assert job2["next_retry_at"] == pytest.approx(second_deadline)
    assert (job2["next_retry_at"] - first_deadline) > (job1["next_retry_at"] - T0)
    q = read_queues(use_fake_redis)
    assert q["jobs"] == []
    assert q["scheduled"] == [("j-backoff", pytest.approx(second_deadline))]

    # Still unavailable before second deadline, then promoted and dead-lettered at attempt 3.
    clock["now"] = second_deadline - 0.01
    assert worker.promote_due_jobs() == (0, 0)
    assert worker.process_next_job() is False

    clock["now"] = second_deadline
    assert worker.promote_due_jobs() == (1, 0)
    assert worker.process_next_job() is True
    final_job = read_job(use_fake_redis, "j-backoff")
    assert final_job["status"] == "failed"
    assert final_job["attempts"] == worker.MAX_ATTEMPTS
    assert final_job["dead_letter"] is True
    assert "next_retry_at" not in final_job
    q = read_queues(use_fake_redis)
    assert q["dead"] == ["j-backoff"]
    assert q["scheduled"] == []
    assert q["jobs"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_stale_owner_cannot_schedule_retry(
    use_fake_redis, monkeypatch, caplog
):
    _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker.random, "uniform", lambda _a, _b: 0.0)
    seed_job(
        use_fake_redis,
        "j-stale-owner",
        task_name="process_file",
        payload={"filename": "race.pdf"},
        status="queued",
        enqueue=True,
    )

    def hijack_and_fail(job):
        # Simulate ownership transfer to a newer worker before failure update runs.
        current = json.loads(use_fake_redis.get(f"queueforge:job:{job['job_id']}"))
        current["worker_token"] = "tok-newer-owner"
        use_fake_redis.set(
            f"queueforge:job:{job['job_id']}", json.dumps(current)
        )
        raise RuntimeError("stale worker failure")

    monkeypatch.setattr(worker, "execute_job", hijack_and_fail)

    with caplog.at_level(logging.WARNING):
        assert worker.process_next_job() is True

    assert "Job j-stale-owner failure update rejected: ownership changed" in caplog.text
    job = read_job(use_fake_redis, "j-stale-owner")
    assert job["status"] == "processing"
    assert job["worker_token"] == "tok-newer-owner"
    assert "error" not in job
    assert "next_retry_at" not in job
    q = read_queues(use_fake_redis)
    assert q["scheduled"] == []
    assert q["jobs"] == []
    assert q["dead"] == []
    assert q["processing"] == ["j-stale-owner"]
    assert len(q["leases"]) == 1
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_permanent_error_moves_directly_to_dlq(
    use_fake_redis, monkeypatch, caplog
):
    _make_fake_clock(monkeypatch, T0)
    seed_job(
        use_fake_redis,
        "j-perm-job",
        task_name="process_file",
        payload={"filename": "invalid.pdf"},
        status="queued",
        enqueue=True,
    )

    def fail_permanently(_job):
        raise worker.PermanentJobError("p" * 1200)

    def unexpected_backoff(_attempt):
        raise AssertionError("next_retry_delay should not be called for PermanentJobError")

    monkeypatch.setattr(worker, "execute_job", fail_permanently)
    monkeypatch.setattr(worker, "next_retry_delay", unexpected_backoff)

    with caplog.at_level(logging.ERROR):
        assert worker.process_next_job() is True

    assert "Job j-perm-job permanently failed. Moved to DLQ." in caplog.text
    assert worker.process_next_job() is False

    job = read_job(use_fake_redis, "j-perm-job")
    assert job["status"] == "failed"
    assert job["attempts"] == 1
    assert job["attempts"] < worker.MAX_ATTEMPTS
    assert job["dead_letter"] is True
    assert "failed_at" in job
    assert "next_retry_at" not in job
    assert "worker_token" not in job
    assert "lease_expires_at" not in job

    assert len(job["attempt_history"]) == 1
    entry = job["attempt_history"][0]
    assert entry["attempt"] == 1
    assert entry["outcome"] == "dead_lettered"
    assert entry["error"] == "p" * 1000
    assert entry["worker_token"]
    assert entry["started_at"]
    assert entry["ended_at"]
    assert "retry_at" not in entry

    q = read_queues(use_fake_redis)
    assert q["dead"] == ["j-perm-job"]
    assert q["scheduled"] == []
    assert q["jobs"] == []
    assert q["processing"] == []
    assert q["leases"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_permanent_error_respects_stale_owner_fencing(
    use_fake_redis, monkeypatch, caplog
):
    _make_fake_clock(monkeypatch, T0)
    seed_job(
        use_fake_redis,
        "j-perm-fence",
        task_name="process_file",
        payload={"filename": "race.pdf"},
        status="queued",
        enqueue=True,
    )

    def hijack_and_fail_permanently(job):
        current = json.loads(use_fake_redis.get(f"queueforge:job:{job['job_id']}"))
        current["worker_token"] = "tok-new-owner"
        use_fake_redis.set(
            f"queueforge:job:{job['job_id']}", json.dumps(current)
        )
        raise worker.PermanentJobError("stale permanent failure")

    monkeypatch.setattr(worker, "execute_job", hijack_and_fail_permanently)

    with caplog.at_level(logging.WARNING):
        assert worker.process_next_job() is True

    assert "Job j-perm-fence failure update rejected: ownership changed" in caplog.text
    job = read_job(use_fake_redis, "j-perm-fence")
    assert job["status"] == "processing"
    assert job["worker_token"] == "tok-new-owner"
    assert "error" not in job
    assert "dead_letter" not in job
    assert "attempt_history" not in job
    q = read_queues(use_fake_redis)
    assert q["dead"] == []
    assert q["scheduled"] == []
    assert q["jobs"] == []
    assert q["processing"] == ["j-perm-fence"]
    assert len(q["leases"]) == 1
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_heartbeat_renews_lease_and_stops_before_complete(
    use_fake_redis, monkeypatch
):
    clock = _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    seed_job(
        use_fake_redis,
        "j-hb-ok",
        task_name="process_file",
        payload={"filename": "long.pdf"},
        status="queued",
        enqueue=True,
    )

    renewed_event = threading.Event()
    events = []
    heartbeat_threads = []
    heartbeat_alive_at_complete = []
    renew_results = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        if script is worker.RENEW_LEASE_SCRIPT:
            heartbeat_threads.append(threading.current_thread())
            res = real_eval(script, keys=keys, args=args)
            renew_results.append(int(res))
            events.append("renew")
            renewed_event.set()
            return res
        if script is worker.COMPLETE_SCRIPT:
            heartbeat_alive_at_complete.extend(
                t.is_alive() for t in heartbeat_threads
            )
            events.append("complete")
        return real_eval(script, keys=keys, args=args)

    def slow_execute(job):
        # Advance simulated time so renewal strictly extends the initial lease.
        clock["now"] = T0 + 50.0
        assert renewed_event.wait(timeout=2.0), "heartbeat never renewed lease"
        return {"message": "done", "filename": job["payload"]["filename"]}

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", slow_execute)

    assert worker.process_next_job() is True

    assert renew_results and all(r == 1 for r in renew_results)
    assert events[-1] == "complete"
    assert heartbeat_threads
    assert all(not alive for alive in heartbeat_alive_at_complete)
    assert all(not t.is_alive() for t in heartbeat_threads)

    job = read_job(use_fake_redis, "j-hb-ok")
    assert job["status"] == "completed"
    assert job["result"] == {"message": "done", "filename": "long.pdf"}
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_heartbeat_stops_before_fail_and_preserves_retry(
    use_fake_redis, monkeypatch
):
    clock = _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(worker.random, "uniform", lambda _a, _b: 0.0)
    seed_job(
        use_fake_redis,
        "j-hb-fail",
        task_name="process_file",
        payload={"filename": "fail.pdf"},
        status="queued",
        enqueue=True,
    )

    renewed_event = threading.Event()
    events = []
    heartbeat_threads = []
    heartbeat_alive_at_fail = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        if script is worker.RENEW_LEASE_SCRIPT:
            heartbeat_threads.append(threading.current_thread())
            res = real_eval(script, keys=keys, args=args)
            events.append("renew")
            renewed_event.set()
            return res
        if script is worker.FAIL_SCRIPT:
            heartbeat_alive_at_fail.extend(
                t.is_alive() for t in heartbeat_threads
            )
            events.append("fail")
        return real_eval(script, keys=keys, args=args)

    def slow_fail(_job):
        clock["now"] = T0 + 20.0
        assert renewed_event.wait(timeout=2.0), "heartbeat never renewed lease"
        raise RuntimeError("boom after renewal")

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", slow_fail)

    assert worker.process_next_job() is True

    assert "renew" in events
    assert events[-1] == "fail"
    assert all(not alive for alive in heartbeat_alive_at_fail)
    assert all(not t.is_alive() for t in heartbeat_threads)

    job = read_job(use_fake_redis, "j-hb-fail")
    assert job["status"] == "scheduled"
    assert job["attempts"] == 1
    assert job["next_retry_at"] == pytest.approx(T0 + 25.0)
    assert job["attempt_history"][0]["outcome"] == "retry_scheduled"
    assert job["attempt_history"][0]["error"] == "boom after renewal"
    assert read_queues(use_fake_redis)["jobs"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_heartbeat_ownership_loss_blocks_complete(
    use_fake_redis, monkeypatch, caplog
):
    _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    seed_job(
        use_fake_redis,
        "j-hb-lost-ok",
        task_name="process_file",
        payload={"filename": "stolen.pdf"},
        status="queued",
        enqueue=True,
    )

    ownership_lost_event = threading.Event()
    called_scripts = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        if script is worker.RENEW_LEASE_SCRIPT:
            res = real_eval(script, keys=keys, args=args)
            if int(res) == 0:
                ownership_lost_event.set()
            called_scripts.append("renew")
            return res
        if script is worker.COMPLETE_SCRIPT:
            called_scripts.append("complete")
        elif script is worker.FAIL_SCRIPT:
            called_scripts.append("fail")
        return real_eval(script, keys=keys, args=args)

    def hijack_and_succeed(job):
        current = json.loads(use_fake_redis.get(f"queueforge:job:{job['job_id']}"))
        current["worker_token"] = "tok-new-owner"
        use_fake_redis.set(
            f"queueforge:job:{job['job_id']}", json.dumps(current)
        )
        assert ownership_lost_event.wait(timeout=2.0), "heartbeat never detected loss"
        return {"message": "stale completion"}

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", hijack_and_succeed)

    with caplog.at_level(logging.WARNING):
        assert worker.process_next_job() is True

    assert "complete" not in called_scripts
    assert "fail" not in called_scripts
    assert "ownership lost" in caplog.text

    job = read_job(use_fake_redis, "j-hb-lost-ok")
    assert job["status"] == "processing"
    assert job["worker_token"] == "tok-new-owner"
    assert "result" not in job
    assert "completed_at" not in job
    assert "error" not in job
    assert "attempt_history" not in job
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_heartbeat_ownership_loss_blocks_fail(
    use_fake_redis, monkeypatch, caplog
):
    _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    seed_job(
        use_fake_redis,
        "j-hb-lost-fail",
        task_name="process_file",
        payload={"filename": "stolen_fail.pdf"},
        status="queued",
        enqueue=True,
    )

    ownership_lost_event = threading.Event()
    called_scripts = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        if script is worker.RENEW_LEASE_SCRIPT:
            res = real_eval(script, keys=keys, args=args)
            if int(res) == 0:
                ownership_lost_event.set()
            called_scripts.append("renew")
            return res
        if script is worker.COMPLETE_SCRIPT:
            called_scripts.append("complete")
        elif script is worker.FAIL_SCRIPT:
            called_scripts.append("fail")
        return real_eval(script, keys=keys, args=args)

    def hijack_and_fail(job):
        current = json.loads(use_fake_redis.get(f"queueforge:job:{job['job_id']}"))
        current["worker_token"] = "tok-new-owner"
        use_fake_redis.set(
            f"queueforge:job:{job['job_id']}", json.dumps(current)
        )
        assert ownership_lost_event.wait(timeout=2.0), "heartbeat never detected loss"
        raise RuntimeError("stale worker failure")

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", hijack_and_fail)

    with caplog.at_level(logging.WARNING):
        assert worker.process_next_job() is True

    assert "complete" not in called_scripts
    assert "fail" not in called_scripts
    assert "ownership lost" in caplog.text

    job = read_job(use_fake_redis, "j-hb-lost-fail")
    assert job["status"] == "processing"
    assert job["worker_token"] == "tok-new-owner"
    assert "error" not in job
    assert "next_retry_at" not in job
    assert "dead_letter" not in job
    assert "attempt_history" not in job
    q = read_queues(use_fake_redis)
    assert q["scheduled"] == []
    assert q["dead"] == []
    assert q["jobs"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_heartbeat_survives_transient_renewal_error(
    use_fake_redis, monkeypatch
):
    clock = _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    seed_job(
        use_fake_redis,
        "j-hb-blip",
        task_name="process_file",
        payload={"filename": "blip.pdf"},
        status="queued",
        enqueue=True,
    )

    renew_attempts = {"count": 0}
    recovered_event = threading.Event()
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        if script is worker.RENEW_LEASE_SCRIPT:
            renew_attempts["count"] += 1
            if renew_attempts["count"] == 1:
                raise RuntimeError("temporary redis timeout")
            res = real_eval(script, keys=keys, args=args)
            recovered_event.set()
            return res
        return real_eval(script, keys=keys, args=args)

    def execute_after_blip(job):
        clock["now"] = T0 + 30.0
        assert recovered_event.wait(timeout=2.0), "heartbeat did not retry after error"
        return {"message": "ok", "filename": job["payload"]["filename"]}

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", execute_after_blip)

    assert worker.process_next_job() is True
    assert renew_attempts["count"] >= 2
    assert read_job(use_fake_redis, "j-hb-blip")["status"] == "completed"
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_heartbeat_stops_on_base_exception(
    use_fake_redis, monkeypatch
):
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    seed_job(
        use_fake_redis,
        "j-hb-interrupt",
        task_name="process_file",
        payload={"filename": "stop.pdf"},
        status="queued",
        enqueue=True,
    )

    renewed_event = threading.Event()
    heartbeat_threads = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        if script is worker.RENEW_LEASE_SCRIPT:
            heartbeat_threads.append(threading.current_thread())
            res = real_eval(script, keys=keys, args=args)
            renewed_event.set()
            return res
        return real_eval(script, keys=keys, args=args)

    def interrupt_job(_job):
        assert renewed_event.wait(timeout=2.0)
        raise KeyboardInterrupt("simulated shutdown interrupt")

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", interrupt_job)

    with pytest.raises(KeyboardInterrupt, match="simulated shutdown interrupt"):
        worker.process_next_job()

    assert heartbeat_threads
    assert all(not t.is_alive() for t in heartbeat_threads)


def test_process_next_job_heartbeat_join_timeout_skips_complete(
    use_fake_redis, monkeypatch, caplog
):
    _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(worker, "HEARTBEAT_JOIN_TIMEOUT_SECONDS", 0.05)
    seed_job(
        use_fake_redis,
        "j-hb-timeout-ok",
        task_name="process_file",
        payload={"filename": "hang.pdf"},
        status="queued",
        enqueue=True,
    )

    renewal_started = threading.Event()
    release_renewal = threading.Event()
    heartbeat_threads = []
    called_scripts = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        if script is worker.RENEW_LEASE_SCRIPT:
            heartbeat_threads.append(threading.current_thread())
            renewal_started.set()
            assert release_renewal.wait(timeout=2.0)
            return real_eval(script, keys=keys, args=args)
        if script is worker.COMPLETE_SCRIPT:
            called_scripts.append("complete")
        elif script is worker.FAIL_SCRIPT:
            called_scripts.append("fail")
        return real_eval(script, keys=keys, args=args)

    def execute_while_renewal_hung(_job):
        assert renewal_started.wait(timeout=2.0), "heartbeat never started renewal"
        return {"message": "done"}

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", execute_while_renewal_hung)

    try:
        with caplog.at_level(logging.WARNING):
            assert worker.process_next_job() is True

        assert "complete" not in called_scripts
        assert "fail" not in called_scripts
        assert "did not stop before join timeout" in caplog.text
        assert "skipping completion/failure update" in caplog.text

        job = read_job(use_fake_redis, "j-hb-timeout-ok")
        assert job["status"] == "processing"
        assert job["worker_token"]
        assert "result" not in job
        assert "completed_at" not in job
        assert "error" not in job
        q = read_queues(use_fake_redis)
        assert q["processing"] == ["j-hb-timeout-ok"]
        assert len(q["leases"]) == 1
        assert q["jobs"] == []
        assert q["scheduled"] == []
        assert q["dead"] == []
        assert_queueforge_invariants(use_fake_redis)
    finally:
        release_renewal.set()
        for t in heartbeat_threads:
            t.join(timeout=2.0)

    assert heartbeat_threads
    assert all(not t.is_alive() for t in heartbeat_threads)


@pytest.mark.parametrize(
    "error_factory",
    [
        lambda: RuntimeError("transient error during hung heartbeat"),
        lambda: worker.PermanentJobError("permanent error during hung heartbeat"),
    ],
    ids=["transient", "permanent"],
)
def test_process_next_job_heartbeat_join_timeout_skips_fail(
    use_fake_redis, monkeypatch, caplog, error_factory
):
    _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(worker, "HEARTBEAT_JOIN_TIMEOUT_SECONDS", 0.05)
    seed_job(
        use_fake_redis,
        "j-hb-timeout-fail",
        task_name="process_file",
        payload={"filename": "hang_fail.pdf"},
        status="queued",
        enqueue=True,
    )

    renewal_started = threading.Event()
    release_renewal = threading.Event()
    heartbeat_threads = []
    called_scripts = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        if script is worker.RENEW_LEASE_SCRIPT:
            heartbeat_threads.append(threading.current_thread())
            renewal_started.set()
            assert release_renewal.wait(timeout=2.0)
            return real_eval(script, keys=keys, args=args)
        if script is worker.COMPLETE_SCRIPT:
            called_scripts.append("complete")
        elif script is worker.FAIL_SCRIPT:
            called_scripts.append("fail")
        return real_eval(script, keys=keys, args=args)

    def fail_while_renewal_hung(_job):
        assert renewal_started.wait(timeout=2.0), "heartbeat never started renewal"
        raise error_factory()

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", fail_while_renewal_hung)

    try:
        with caplog.at_level(logging.WARNING):
            assert worker.process_next_job() is True

        assert "complete" not in called_scripts
        assert "fail" not in called_scripts
        assert "did not stop before join timeout" in caplog.text
        assert "skipping completion/failure update" in caplog.text

        job = read_job(use_fake_redis, "j-hb-timeout-fail")
        assert job["status"] == "processing"
        assert job["worker_token"]
        assert "error" not in job
        assert "next_retry_at" not in job
        assert "dead_letter" not in job
        assert "attempt_history" not in job
        q = read_queues(use_fake_redis)
        assert q["processing"] == ["j-hb-timeout-fail"]
        assert len(q["leases"]) == 1
        assert q["jobs"] == []
        assert q["scheduled"] == []
        assert q["dead"] == []
        assert_queueforge_invariants(use_fake_redis)
    finally:
        release_renewal.set()
        for t in heartbeat_threads:
            t.join(timeout=2.0)

    assert heartbeat_threads
    assert all(not t.is_alive() for t in heartbeat_threads)


@pytest.mark.parametrize(
    "final_status, extra_fields",
    [
        (
            "completed",
            {
                "result": {"message": "finalized elsewhere"},
                "completed_at": "2026-01-01T00:02:00+00:00",
            },
        ),
        (
            "failed",
            {
                "dead_letter": True,
                "error": "finalized failure elsewhere",
                "failed_at": "2026-01-01T00:02:00+00:00",
            },
        ),
    ],
    ids=["completed", "dead_lettered"],
)
def test_process_next_job_heartbeat_join_timeout_cannot_overwrite_finalized_job(
    use_fake_redis, monkeypatch, caplog, final_status, extra_fields
):
    _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(worker, "HEARTBEAT_JOIN_TIMEOUT_SECONDS", 0.05)
    seed_job(
        use_fake_redis,
        "j-hb-timeout-final",
        task_name="process_file",
        payload={"filename": "final.pdf"},
        status="queued",
        enqueue=True,
    )

    renewal_started = threading.Event()
    release_renewal = threading.Event()
    heartbeat_threads = []
    renew_results = []
    called_scripts = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        if script is worker.RENEW_LEASE_SCRIPT:
            heartbeat_threads.append(threading.current_thread())
            renewal_started.set()
            assert release_renewal.wait(timeout=2.0)
            res = real_eval(script, keys=keys, args=args)
            renew_results.append(int(res) if res is not None else 0)
            return res
        if script is worker.COMPLETE_SCRIPT:
            called_scripts.append("complete")
        elif script is worker.FAIL_SCRIPT:
            called_scripts.append("fail")
        return real_eval(script, keys=keys, args=args)

    def execute_while_renewal_hung(_job):
        assert renewal_started.wait(timeout=2.0), "heartbeat never started renewal"
        return {"message": "should not commit"}

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", execute_while_renewal_hung)

    try:
        with caplog.at_level(logging.WARNING):
            assert worker.process_next_job() is True

        assert "complete" not in called_scripts
        assert "fail" not in called_scripts
        assert "did not stop before join timeout" in caplog.text

        # Simulate external finalization (e.g., recovery/reclaim) before hung heartbeat returns.
        finalized = read_job(use_fake_redis, "j-hb-timeout-final")
        finalized["status"] = final_status
        finalized.pop("worker_token", None)
        finalized.pop("lease_expires_at", None)
        finalized.update(extra_fields)
        use_fake_redis.set(
            "queueforge:job:j-hb-timeout-final", json.dumps(finalized)
        )
        use_fake_redis.lrem(worker.PROCESSING_QUEUE, 0, "j-hb-timeout-final")
        use_fake_redis.zrem(worker.LEASES_QUEUE, "j-hb-timeout-final")
        if final_status == "failed":
            use_fake_redis.lpush(worker.DLQ_NAME, "j-hb-timeout-final")
        snapshot = read_job(use_fake_redis, "j-hb-timeout-final")
    finally:
        release_renewal.set()
        for t in heartbeat_threads:
            t.join(timeout=2.0)

    # Late renewal must be rejected and must not issue any further renewal after waking up.
    assert renew_results == [0]
    assert all(not t.is_alive() for t in heartbeat_threads)
    assert read_job(use_fake_redis, "j-hb-timeout-final") == snapshot
    q = read_queues(use_fake_redis)
    assert q["processing"] == []
    assert q["leases"] == []
    if final_status == "failed":
        assert q["dead"] == ["j-hb-timeout-final"]
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_heartbeat_backward_clock_preserves_ownership_and_lease(
    use_fake_redis, monkeypatch, caplog
):
    clock = _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    seed_job(
        use_fake_redis,
        "j-hb-clock-back",
        task_name="process_file",
        payload={"filename": "clock.pdf"},
        status="queued",
        enqueue=True,
    )

    backward_seen = threading.Event()
    extended_seen = threading.Event()
    renew_codes = []
    heartbeat_threads = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        res = real_eval(script, keys=keys, args=args)
        if script is worker.RENEW_LEASE_SCRIPT:
            heartbeat_threads.append(threading.current_thread())
            code = int(res) if res is not None else 0
            renew_codes.append(code)
            if code == 2:
                backward_seen.set()
            elif code == 1 and backward_seen.is_set():
                extended_seen.set()
        return res

    def execute_across_clock_step(job):
        initial_lease = T0 + worker.LEASE_SECONDS
        clock["now"] = T0 - 60.0
        assert backward_seen.wait(timeout=2.0), "heartbeat never saw backward clock"

        # Existing lease must not be shortened.
        mid_job = read_job(use_fake_redis, job["job_id"])
        assert mid_job["lease_expires_at"] == initial_lease
        assert read_queues(use_fake_redis)["leases"] == [
            (job["job_id"], initial_lease)
        ]

        # Once the clock advances past the claim time, renewal extends the lease.
        clock["now"] = T0 + 50.0
        assert extended_seen.wait(timeout=2.0), "heartbeat did not resume renewing"
        renewed_job = read_job(use_fake_redis, job["job_id"])
        assert renewed_job["lease_expires_at"] == T0 + 50.0 + worker.LEASE_SECONDS
        return {"message": "done", "filename": job["payload"]["filename"]}

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", execute_across_clock_step)

    with caplog.at_level(logging.WARNING):
        assert worker.process_next_job() is True

    assert 2 in renew_codes
    assert 1 in renew_codes
    assert "invalid or non-advancing lease expiry" in caplog.text
    assert "ownership lost" not in caplog.text
    assert all(not t.is_alive() for t in heartbeat_threads)

    job = read_job(use_fake_redis, "j-hb-clock-back")
    assert job["status"] == "completed"
    assert job["result"] == {"message": "done", "filename": "clock.pdf"}
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_heartbeat_backward_clock_preserves_fail_retry(
    use_fake_redis, monkeypatch, caplog
):
    clock = _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(worker.random, "uniform", lambda _a, _b: 0.0)
    seed_job(
        use_fake_redis,
        "j-hb-clock-fail",
        task_name="process_file",
        payload={"filename": "clock_fail.pdf"},
        status="queued",
        enqueue=True,
    )

    backward_seen = threading.Event()
    renew_codes = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        res = real_eval(script, keys=keys, args=args)
        if script is worker.RENEW_LEASE_SCRIPT:
            code = int(res) if res is not None else 0
            renew_codes.append(code)
            if code == 2:
                backward_seen.set()
        return res

    def fail_after_backward_clock(_job):
        clock["now"] = T0 - 60.0
        assert backward_seen.wait(timeout=2.0), "heartbeat never saw backward clock"
        raise RuntimeError("transient failure after clock step")

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", fail_after_backward_clock)

    with caplog.at_level(logging.WARNING):
        assert worker.process_next_job() is True

    assert 2 in renew_codes
    assert "ownership lost" not in caplog.text

    job = read_job(use_fake_redis, "j-hb-clock-fail")
    assert job["status"] == "scheduled"
    assert job["attempts"] == 1
    assert job["attempt_history"][0]["outcome"] == "retry_scheduled"
    assert job["attempt_history"][0]["error"] == "transient failure after clock step"
    assert_queueforge_invariants(use_fake_redis)


def test_process_next_job_heartbeat_backward_clock_still_detects_ownership_loss(
    use_fake_redis, monkeypatch, caplog
):
    clock = _make_fake_clock(monkeypatch, T0)
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    seed_job(
        use_fake_redis,
        "j-hb-clock-hijack",
        task_name="process_file",
        payload={"filename": "clock_hijack.pdf"},
        status="queued",
        enqueue=True,
    )

    backward_seen = threading.Event()
    ownership_lost_seen = threading.Event()
    renew_codes = []
    called_scripts = []
    real_eval = worker.redis_eval

    def spy_eval(script, keys=None, args=None):
        res = real_eval(script, keys=keys, args=args)
        if script is worker.RENEW_LEASE_SCRIPT:
            code = int(res) if res is not None else 0
            renew_codes.append(code)
            if code == 2:
                backward_seen.set()
            elif code == 0:
                ownership_lost_seen.set()
        elif script is worker.COMPLETE_SCRIPT:
            called_scripts.append("complete")
        elif script is worker.FAIL_SCRIPT:
            called_scripts.append("fail")
        return res

    def hijack_during_backward_clock(job):
        clock["now"] = T0 - 60.0
        assert backward_seen.wait(timeout=2.0), "heartbeat never saw backward clock"

        current = read_job(use_fake_redis, job["job_id"])
        current["worker_token"] = "tok-new-owner"
        use_fake_redis.set(
            f"queueforge:job:{job['job_id']}", json.dumps(current)
        )
        assert ownership_lost_seen.wait(timeout=2.0), (
            "heartbeat did not detect real ownership loss during backward clock"
        )
        return {"message": "stale completion"}

    monkeypatch.setattr(worker, "redis_eval", spy_eval)
    monkeypatch.setattr(worker, "execute_job", hijack_during_backward_clock)

    with caplog.at_level(logging.WARNING):
        assert worker.process_next_job() is True

    assert 2 in renew_codes
    assert 0 in renew_codes
    assert "complete" not in called_scripts
    assert "fail" not in called_scripts
    assert "ownership lost" in caplog.text

    job = read_job(use_fake_redis, "j-hb-clock-hijack")
    assert job["status"] == "processing"
    assert job["worker_token"] == "tok-new-owner"
    assert "result" not in job
    assert_queueforge_invariants(use_fake_redis)







