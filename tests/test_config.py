import os
import subprocess
import sys
from datetime import datetime, timezone

import config
import main
from workers import worker


def test_shared_redis_names_match_existing_contract():
    assert config.QUEUE_NAME == "queueforge:jobs"
    assert config.PROCESSING_QUEUE == "queueforge:processing"
    assert config.DLQ_NAME == "queueforge:dead"
    assert config.SCHEDULED_QUEUE == "queueforge:scheduled"
    assert config.LEASES_QUEUE == "queueforge:leases"

    assert config.JOB_KEY_PREFIX == "queueforge:job:"
    assert config.JOB_KEY_PATTERN == "queueforge:job:*"
    assert config.IDEMPOTENCY_KEY_PREFIX == "queueforge:idempotency:"
    assert config.NO_IDEMPOTENCY_KEY == "queueforge:idempotency:no-key"


def test_key_builders_and_timestamp_helper():
    assert config.build_job_key("job-123") == "queueforge:job:job-123"
    assert config.build_idempotency_key("req-abc") == "queueforge:idempotency:req-abc"

    parsed = datetime.fromisoformat(config.current_timestamp())
    assert parsed.tzinfo is not None
    assert parsed.utcoffset() == timezone.utc.utcoffset(parsed)


def test_config_module_imports_without_env_or_side_effects():
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("UPSTASH_REDIS_REST_URL", "UPSTASH_REDIS_REST_TOKEN")
    }
    proc = subprocess.run(
        [sys.executable, "-c", "import config; print(config.QUEUE_NAME)"],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    assert proc.stdout.strip() == "queueforge:jobs"
    assert not hasattr(config, "redis")


def test_main_and_worker_share_config_references():
    assert main.QUEUE_NAME == config.QUEUE_NAME
    assert main.SCHEDULED_QUEUE == config.SCHEDULED_QUEUE
    assert main.current_timestamp is config.current_timestamp

    assert worker.QUEUE_NAME == config.QUEUE_NAME
    assert worker.PROCESSING_QUEUE == config.PROCESSING_QUEUE
    assert worker.DLQ_NAME == config.DLQ_NAME
    assert worker.SCHEDULED_QUEUE == config.SCHEDULED_QUEUE
    assert worker.LEASES_QUEUE == config.LEASES_QUEUE
    assert worker.current_timestamp is config.current_timestamp


def test_all_lua_scripts_use_shared_job_key_prefix():
    scripts = {
        "main.CREATE_JOB_SCRIPT": main.CREATE_JOB_SCRIPT,
        "worker.PROMOTE_SCRIPT": worker.PROMOTE_SCRIPT,
        "worker.CLAIM_SCRIPT": worker.CLAIM_SCRIPT,
        "worker.COMPLETE_SCRIPT": worker.COMPLETE_SCRIPT,
        "worker.RENEW_LEASE_SCRIPT": worker.RENEW_LEASE_SCRIPT,
        "worker.FAIL_SCRIPT": worker.FAIL_SCRIPT,
        "worker.RECOVER_SCRIPT": worker.RECOVER_SCRIPT,
    }
    for name, script in scripts.items():
        assert config.JOB_KEY_PREFIX in script, f"{name} missing JOB_KEY_PREFIX"
        assert "__JOB_KEY_PREFIX__" not in script, f"{name} left placeholder"


def test_worker_only_constants_remain_unchanged():
    assert worker.MAX_ATTEMPTS == 3
    assert worker.LEASE_SECONDS == 300
    assert worker.HEARTBEAT_INTERVAL_SECONDS == worker.LEASE_SECONDS / 3
    assert worker.HEARTBEAT_JOIN_TIMEOUT_SECONDS == 5.0
    assert worker.PROMOTE_BATCH_SIZE == 50
    assert worker.MAX_PROMOTE_BATCHES_PER_TICK == 5
    assert worker.RECOVERY_BATCH_SIZE == 50
    assert worker.MAX_RECOVERY_BATCHES_PER_TICK == 5
    assert worker.RECOVERY_INTERVAL_SECONDS == 10.0
    assert worker.RECOVERY_JITTER_RATIO == 0.2
    assert worker.RETRY_BASE_DELAY_SECONDS == 5.0
    assert worker.RETRY_MAX_DELAY_SECONDS == 300.0
    assert worker.RETRY_JITTER_RATIO == 0.2


def test_worker_direct_script_invocation_imports_shared_config():
    env = dict(os.environ)
    env["UPSTASH_REDIS_REST_URL"] = "https://offline-test.invalid"
    env["UPSTASH_REDIS_REST_TOKEN"] = "offline-test-token"
    env.pop("PYTHONPATH", None)
    code = (
        "import runpy, sys; "
        "ns = runpy.run_path('workers/worker.py', run_name='not_main'); "
        "print(ns['QUEUE_NAME'], ns['LEASES_QUEUE'])"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )
    assert proc.stdout.strip() == f"{config.QUEUE_NAME} {config.LEASES_QUEUE}"
