import json
import os

# Force offline dummy credentials BEFORE importing main or workers.worker.
# python-dotenv load_dotenv() defaults to override=False, so these prevent
# accidental connection to any real Upstash Redis instance during import.
os.environ["UPSTASH_REDIS_REST_URL"] = "https://offline-test.invalid"
os.environ["UPSTASH_REDIS_REST_TOKEN"] = "offline-test-token"

import fakeredis  # noqa: E402
import pytest  # noqa: E402

import main  # noqa: E402
from workers import worker  # noqa: E402


class FakeRedisAdapter(fakeredis.FakeRedis):
    """Adapts upstash_redis.Redis.eval(script, keys, args) to fakeredis."""

    def eval(self, script, keys=None, args=None):
        keys = keys or []
        args = args or []
        return super().eval(
            script,
            len(keys),
            *(keys + args),
        )


def make_client(server):
    """Create a FakeRedisAdapter bound to the given FakeServer."""
    return FakeRedisAdapter(server=server, decode_responses=True)


def seed_job(
    redis_client,
    job_id,
    *,
    status="queued",
    task_name="process_file",
    payload=None,
    attempts=None,
    worker_token=None,
    lease_expires_at=None,
    scheduled_at=None,
    created_at="2023-11-14T22:13:20+00:00",
    updated_at="2023-11-14T22:13:20+00:00",
    started_at=None,
    last_started_at=None,
    error=None,
    failed_at=None,
    dead_letter=None,
    enqueue=False,
    add_processing=False,
    schedule_score=None,
    lease_score=None,
    add_dlq=False,
):
    """Deterministically seed a job record and optional queue entries."""
    job = {
        "job_id": job_id,
        "task_name": task_name,
        "payload": {"filename": f"{job_id}.pdf"} if payload is None else payload,
        "status": status,
        "created_at": created_at,
        "updated_at": updated_at,
    }
    if attempts is not None:
        job["attempts"] = attempts
    if worker_token is not None:
        job["worker_token"] = worker_token
    if lease_expires_at is not None:
        job["lease_expires_at"] = lease_expires_at
    if scheduled_at is not None:
        job["scheduled_at"] = scheduled_at
    if started_at is not None:
        job["started_at"] = started_at
    if last_started_at is not None:
        job["last_started_at"] = last_started_at
    if error is not None:
        job["error"] = error
    if failed_at is not None:
        job["failed_at"] = failed_at
    if dead_letter is not None:
        job["dead_letter"] = dead_letter

    redis_client.set(f"queueforge:job:{job_id}", json.dumps(job))

    if enqueue:
        redis_client.lpush(worker.QUEUE_NAME, job_id)
    if add_processing:
        redis_client.lpush(worker.PROCESSING_QUEUE, job_id)
    if schedule_score is not None:
        redis_client.zadd(worker.SCHEDULED_QUEUE, {job_id: schedule_score})
    if lease_score is not None:
        redis_client.zadd(worker.LEASES_QUEUE, {job_id: lease_score})
    if add_dlq:
        redis_client.lpush(worker.DLQ_NAME, job_id)

    return job


def read_job(redis_client, job_id):
    raw = redis_client.get(f"queueforge:job:{job_id}")
    return json.loads(raw) if raw is not None else None


def read_queues(redis_client):
    return {
        "jobs": redis_client.lrange(worker.QUEUE_NAME, 0, -1),
        "processing": redis_client.lrange(worker.PROCESSING_QUEUE, 0, -1),
        "dead": redis_client.lrange(worker.DLQ_NAME, 0, -1),
        "scheduled": redis_client.zrange(
            worker.SCHEDULED_QUEUE, 0, -1, withscores=True
        ),
        "leases": redis_client.zrange(
            worker.LEASES_QUEUE, 0, -1, withscores=True
        ),
    }


def assert_queueforge_invariants(redis_client):
    """Verify core QueueForge Redis state invariants."""
    q = read_queues(redis_client)
    jobs_set = set(q["jobs"])
    processing_set = set(q["processing"])
    dead_set = set(q["dead"])
    lease_map = dict(q["leases"])

    # No job should simultaneously be queued and processing.
    assert jobs_set.isdisjoint(processing_set), (
        f"Overlap between jobs and processing: {jobs_set & processing_set}"
    )

    for key in redis_client.keys("queueforge:job:*"):
        raw = redis_client.get(key)
        if not raw:
            continue
        job = json.loads(raw)
        job_id = job["job_id"]
        status = job.get("status")

        if status == "completed":
            assert job_id not in jobs_set
            assert job_id not in processing_set
            assert job_id not in lease_map
            assert "worker_token" not in job
            assert "lease_expires_at" not in job
        elif status == "failed":
            assert job_id not in jobs_set
            assert job_id not in processing_set
            assert job_id not in lease_map
            assert "worker_token" not in job
            assert "lease_expires_at" not in job
            if job.get("dead_letter"):
                assert job_id in dead_set
        elif status == "processing":
            assert job.get("worker_token")
            assert job_id in lease_map


@pytest.fixture(autouse=True)
def use_fake_redis(monkeypatch):
    """Provide a fresh isolated FakeServer per test, patching API and worker."""
    server = fakeredis.FakeServer()
    test_redis = make_client(server)
    monkeypatch.setattr(main, "redis", test_redis)
    monkeypatch.setattr(worker, "redis", test_redis)
    yield test_redis
    test_redis.flushall()


@pytest.fixture
def redis_server(use_fake_redis):
    """Expose the isolated FakeServer backing the current test's FakeRedis."""
    return use_fake_redis.connection_pool.connection_kwargs["server"]