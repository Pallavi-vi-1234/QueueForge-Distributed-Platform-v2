import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from workers import worker
from tests.conftest import (
    assert_queueforge_invariants,
    make_client,
    read_job,
    read_queues,
    seed_job,
)

T0 = 1_700_000_000.0
ISO_0 = "2023-11-14T22:13:20+00:00"
ISO_1 = "2023-11-14T22:18:30+00:00"
ISO_2 = "2023-11-14T22:19:00+00:00"


def test_concurrent_claims_single_job_has_exactly_one_winner(use_fake_redis, redis_server):
    seed_job(use_fake_redis, "j-single", status="queued", enqueue=True)
    num_workers = 8
    barrier = threading.Barrier(num_workers)

    def attempt_claim(idx):
        client = make_client(redis_server)
        barrier.wait()
        return client.eval(
            worker.CLAIM_SCRIPT,
            keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
            args=[f"tok-{idx}", "300"],
        )

    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        results = list(executor.map(attempt_claim, range(num_workers)))

    winners = [r for r in results if r is not None]
    assert len(winners) == 1
    assert winners[0][0] == "j-single"

    job = read_job(use_fake_redis, "j-single")
    assert job["attempts"] == 1
    assert job["status"] == "processing"
    q = read_queues(use_fake_redis)
    assert q["jobs"] == []
    assert q["processing"] == ["j-single"]
    assert len(q["leases"]) == 1
    assert_queueforge_invariants(use_fake_redis)


def test_concurrent_workers_drain_multiple_jobs_without_duplicates(
    use_fake_redis, redis_server
):
    num_jobs = 20
    num_workers = 8
    for i in range(num_jobs):
        seed_job(use_fake_redis, f"j-{i}", status="queued", enqueue=True)

    barrier = threading.Barrier(num_workers)

    def drain(worker_idx):
        client = make_client(redis_server)
        barrier.wait()
        claimed_ids = []
        seq = 0
        while True:
            seq += 1
            res = client.eval(
                worker.CLAIM_SCRIPT,
                keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
                args=[f"w{worker_idx}-t{seq}", "300"],
            )
            if not res:
                break
            claimed_ids.append(res[0])
        return claimed_ids

    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        all_lists = list(executor.map(drain, range(num_workers)))

    all_claimed = [job_id for sublist in all_lists for job_id in sublist]
    assert len(all_claimed) == num_jobs
    assert len(set(all_claimed)) == num_jobs

    q = read_queues(use_fake_redis)
    assert q["jobs"] == []
    assert len(q["processing"]) == num_jobs
    assert len(q["leases"]) == num_jobs
    assert_queueforge_invariants(use_fake_redis)


def test_concurrent_recovery_has_no_duplicate_requeues(
    use_fake_redis, redis_server, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)
    num_jobs = 10
    num_threads = 5
    for i in range(num_jobs):
        seed_job(
            use_fake_redis,
            f"j-exp-{i}",
            status="processing",
            attempts=1,
            worker_token=f"tok-{i}",
            lease_expires_at=T0 - 1,
            add_processing=True,
            lease_score=T0 - 1,
        )

    barrier = threading.Barrier(num_threads)

    def run_recover(_):
        client = make_client(redis_server)
        barrier.wait()
        return client.eval(
            worker.RECOVER_SCRIPT,
            keys=[
                worker.LEASES_QUEUE,
                worker.PROCESSING_QUEUE,
                worker.QUEUE_NAME,
                worker.DLQ_NAME,
            ],
            args=["3"],
        )

    with ThreadPoolExecutor(max_workers=num_threads) as executor:
        outcomes = list(executor.map(run_recover, range(num_threads)))

    total_recovered = sum(int(o[0]) for o in outcomes)
    total_dlq = sum(int(o[1]) for o in outcomes)
    assert total_recovered == num_jobs
    assert total_dlq == 0

    q = read_queues(use_fake_redis)
    assert len(q["jobs"]) == num_jobs
    assert len(set(q["jobs"])) == num_jobs
    assert q["processing"] == []
    assert q["leases"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_concurrent_promote_and_claim_no_double_claim(
    use_fake_redis, redis_server, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)
    num_jobs = 10
    for i in range(num_jobs):
        seed_job(
            use_fake_redis,
            f"j-sched-{i}",
            status="scheduled",
            schedule_score=T0 - (num_jobs - i),
        )

    barrier = threading.Barrier(8)

    def promoter(_):
        client = make_client(redis_server)
        barrier.wait()
        promoted_total = 0
        while True:
            res = client.eval(
                worker.PROMOTE_SCRIPT,
                keys=[worker.SCHEDULED_QUEUE, worker.QUEUE_NAME],
                args=["50"],
            )
            promoted = int(res[0])
            cleaned = int(res[1])
            has_more = int(res[2])
            promoted_total += promoted
            if promoted == 0 and cleaned == 0 and has_more == 0:
                break
        return ("promote", promoted_total)

    def claimer(idx):
        client = make_client(redis_server)
        barrier.wait()
        claimed = []
        for seq in range(30):
            res = client.eval(
                worker.CLAIM_SCRIPT,
                keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
                args=[f"c{idx}-t{seq}", "300"],
            )
            if res:
                claimed.append(res[0])
        return ("claim", claimed)

    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(promoter, i) for i in range(4)] + [
            executor.submit(claimer, i) for i in range(4)
        ]
        results = [f.result() for f in futures]

    promoted_total = sum(val for kind, val in results if kind == "promote")
    claimed_all = [j for kind, items in results if kind == "claim" for j in items]

    assert promoted_total == num_jobs
    assert len(claimed_all) == len(set(claimed_all))
    assert read_queues(use_fake_redis)["scheduled"] == []

    # Drain any jobs promoted after claimers finished their loop.
    while worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=[f"cleanup-{len(claimed_all)}", "300"],
    ):
        claimed_all.append("drained")

    assert len(claimed_all) == num_jobs
    assert_queueforge_invariants(use_fake_redis)


def test_competing_complete_vs_recover_has_single_winner(
    use_fake_redis, redis_server, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-race",
        status="processing",
        attempts=1,
        worker_token="tok-a",
        lease_expires_at=T0 - 1,
        add_processing=True,
        lease_score=T0 - 1,
    )
    barrier = threading.Barrier(2)

    def complete_call():
        client = make_client(redis_server)
        barrier.wait()
        return client.eval(
            worker.COMPLETE_SCRIPT,
            keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
            args=["j-race", "tok-a", json.dumps({"winner": "complete"})],
        )

    def recover_call():
        client = make_client(redis_server)
        barrier.wait()
        return client.eval(
            worker.RECOVER_SCRIPT,
            keys=[
                worker.LEASES_QUEUE,
                worker.PROCESSING_QUEUE,
                worker.QUEUE_NAME,
                worker.DLQ_NAME,
            ],
            args=["3"],
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        f_complete = executor.submit(complete_call)
        f_recover = executor.submit(recover_call)
        completed = int(f_complete.result())
        rec = f_recover.result()
        recovered = int(rec[0])

    # Strictly one atomic winner.
    assert (completed == 1 and recovered == 0) or (completed == 0 and recovered == 1)
    q = read_queues(use_fake_redis)
    job = read_job(use_fake_redis, "j-race")
    if completed == 1:
        assert job["status"] == "completed"
        assert q["jobs"] == []
    else:
        assert job["status"] == "queued"
        assert q["jobs"] == ["j-race"]
    assert q["processing"] == []
    assert q["leases"] == []
    assert_queueforge_invariants(use_fake_redis)


def test_stale_worker_cannot_complete_or_fail_after_reclaim(
    use_fake_redis, monkeypatch
):
    clock = {"now": T0}
    monkeypatch.setattr(time, "time", lambda: clock["now"])
    seed_job(use_fake_redis, "j-fence", status="queued", enqueue=True)

    # Worker A claims job with 10s lease.
    claimed_a = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-a", "10"],
    )
    assert claimed_a[0] == "j-fence"

    # Lease expires -> recovered.
    clock["now"] = T0 + 20.0
    rec = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3"],
    )
    assert [int(rec[0]), int(rec[1])] == [1, 0]

    # Worker B reclaims job with a new token.
    claimed_b = worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-b", "300"],
    )
    assert claimed_b[0] == "j-fence"

    # Stale Worker A tries to renew, complete, and fail -> all must be rejected.
    late_renew = worker.redis_eval(
        worker.RENEW_LEASE_SCRIPT,
        keys=[worker.LEASES_QUEUE],
        args=["j-fence", "tok-a", "300"],
    )
    late_complete = worker.redis_eval(
        worker.COMPLETE_SCRIPT,
        keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["j-fence", "tok-a", json.dumps({"from": "stale-a"})],
    )
    late_fail = worker.redis_eval(
        worker.FAIL_SCRIPT,
        keys=[
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.LEASES_QUEUE,
            worker.DLQ_NAME,
        ],
        args=["j-fence", "tok-a", "stale error", "3"],
    )
    assert int(late_renew) == 0
    assert int(late_complete) == 0
    assert int(late_fail) == 0

    mid = read_job(use_fake_redis, "j-fence")
    assert mid["status"] == "processing"
    assert mid["worker_token"] == "tok-b"
    assert mid["attempts"] == 2
    assert "error" not in mid

    # Worker B completes successfully.
    ok_b = worker.redis_eval(
        worker.COMPLETE_SCRIPT,
        keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["j-fence", "tok-b", json.dumps({"from": "worker-b"})],
    )
    assert int(ok_b) == 1
    final = read_job(use_fake_redis, "j-fence")
    assert final["status"] == "completed"
    assert final["result"] == {"from": "worker-b"}
    assert_queueforge_invariants(use_fake_redis)


def test_stale_worker_rejected_after_dlq_transition(use_fake_redis, monkeypatch):
    clock = {"now": T0}
    monkeypatch.setattr(time, "time", lambda: clock["now"])
    seed_job(use_fake_redis, "j-dlq-fence", status="queued", attempts=2, enqueue=True)

    worker.redis_eval(
        worker.CLAIM_SCRIPT,
        keys=[worker.QUEUE_NAME, worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
        args=["tok-a", "10"],
    )
    clock["now"] = T0 + 20.0
    rec = worker.redis_eval(
        worker.RECOVER_SCRIPT,
        keys=[
            worker.LEASES_QUEUE,
            worker.PROCESSING_QUEUE,
            worker.QUEUE_NAME,
            worker.DLQ_NAME,
        ],
        args=["3"],
    )
    assert [int(rec[0]), int(rec[1])] == [0, 1]

    assert int(
        worker.redis_eval(
            worker.RENEW_LEASE_SCRIPT,
            keys=[worker.LEASES_QUEUE],
            args=["j-dlq-fence", "tok-a", "300"],
        )
    ) == 0
    assert int(
        worker.redis_eval(
            worker.COMPLETE_SCRIPT,
            keys=[worker.PROCESSING_QUEUE, worker.LEASES_QUEUE],
            args=["j-dlq-fence", "tok-a", json.dumps({"late": True})],
        )
    ) == 0
    assert int(
        worker.redis_eval(
            worker.FAIL_SCRIPT,
            keys=[
                worker.PROCESSING_QUEUE,
                worker.QUEUE_NAME,
                worker.LEASES_QUEUE,
                worker.DLQ_NAME,
            ],
            args=["j-dlq-fence", "tok-a", "late fail", "3"],
        )
    ) == 0

    final = read_job(use_fake_redis, "j-dlq-fence")
    assert final["status"] == "failed"
    assert final["dead_letter"] is True
    assert final["error"] == "Worker lease expired; maximum attempts reached"
    assert read_queues(use_fake_redis)["dead"] == ["j-dlq-fence"]
    assert_queueforge_invariants(use_fake_redis)


def test_concurrent_renew_vs_recover_single_winner(
    use_fake_redis, redis_server, monkeypatch
):
    monkeypatch.setattr(time, "time", lambda: T0)
    seed_job(
        use_fake_redis,
        "j-rr",
        status="processing",
        attempts=1,
        worker_token="tok-a",
        lease_expires_at=T0 - 1,
        add_processing=True,
        lease_score=T0 - 1,
    )
    barrier = threading.Barrier(2, timeout=5.0)

    def renew_call():
        client = make_client(redis_server)
        barrier.wait()
        return int(
            client.eval(
                worker.RENEW_LEASE_SCRIPT,
                keys=[worker.LEASES_QUEUE],
                args=["j-rr", "tok-a", "300"],
            )
        )

    def recover_call():
        client = make_client(redis_server)
        barrier.wait()
        rec = client.eval(
            worker.RECOVER_SCRIPT,
            keys=[
                worker.LEASES_QUEUE,
                worker.PROCESSING_QUEUE,
                worker.QUEUE_NAME,
                worker.DLQ_NAME,
            ],
            args=["3"],
        )
        return int(rec[0])

    with ThreadPoolExecutor(max_workers=2) as executor:
        f_renew = executor.submit(renew_call)
        f_recover = executor.submit(recover_call)
        renewed = f_renew.result()
        recovered = f_recover.result()

    assert (renewed == 1 and recovered == 0) or (renewed == 0 and recovered == 1)
    q = read_queues(use_fake_redis)
    job = read_job(use_fake_redis, "j-rr")
    if renewed == 1:
        assert job["status"] == "processing"
        assert job["lease_expires_at"] == T0 + 300.0
        assert q["jobs"] == []
        assert q["leases"] == [("j-rr", T0 + 300.0)]
    else:
        assert job["status"] == "queued"
        assert q["jobs"] == ["j-rr"]
        assert q["processing"] == []
        assert q["leases"] == []
    assert_queueforge_invariants(use_fake_redis)

