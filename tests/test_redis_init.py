import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import dotenv
import pytest
import upstash_redis

import main
from workers import worker

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _clean_env_without_redis():
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("UPSTASH_REDIS_REST_URL", "UPSTASH_REDIS_REST_TOKEN")
    }
    env["PYTHONPATH"] = str(PROJECT_ROOT)
    return env


def test_import_main_and_worker_without_credentials_or_redis_init(tmp_path):
    code = (
        "from fastapi.testclient import TestClient; "
        "import config, main; "
        "from workers import worker; "
        "assert not hasattr(config, 'redis'); "
        "assert main.redis is None; "
        "assert worker.redis is None; "
        "client = TestClient(main.app); "
        "assert client.get('/').status_code == 200; "
        "assert client.get('/health').status_code == 200; "
        "assert main.redis is None; "
        "print('ok')"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        cwd=tmp_path,
        env=_clean_env_without_redis(),
        check=True,
    )
    assert proc.stdout.strip() == "ok"


def test_direct_worker_script_imports_without_credentials(tmp_path):
    worker_path = str(PROJECT_ROOT / "workers" / "worker.py")
    env = _clean_env_without_redis()
    env.pop("PYTHONPATH", None)
    code = (
        "import runpy; "
        f"ns = runpy.run_path({worker_path!r}, run_name='not_main'); "
        "assert ns['redis'] is None; "
        "print(ns['QUEUE_NAME'], ns['LEASES_QUEUE'])"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        cwd=tmp_path,
        env=env,
        check=True,
    )
    assert proc.stdout.strip() == "queueforge:jobs queueforge:leases"


@pytest.mark.parametrize(
    "env_url, env_token",
    [
        (None, None),
        ("https://offline-test.invalid", None),
        (None, "offline-test-token"),
        ("", "offline-test-token"),
        ("https://offline-test.invalid", "   "),
    ],
)
def test_main_get_redis_fails_clearly_when_config_missing(
    monkeypatch, env_url, env_token
):
    monkeypatch.setattr(main, "redis", None)
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **kw: False)
    if env_url is None:
        monkeypatch.delenv("UPSTASH_REDIS_REST_URL", raising=False)
    else:
        monkeypatch.setenv("UPSTASH_REDIS_REST_URL", env_url)
    if env_token is None:
        monkeypatch.delenv("UPSTASH_REDIS_REST_TOKEN", raising=False)
    else:
        monkeypatch.setenv("UPSTASH_REDIS_REST_TOKEN", env_token)

    with pytest.raises(
        RuntimeError, match="UPSTASH_REDIS_REST_URL.*UPSTASH_REDIS_REST_TOKEN"
    ):
        main.get_redis()
    assert main.redis is None


def test_worker_get_redis_fails_clearly_when_config_missing(monkeypatch):
    monkeypatch.setattr(worker, "redis", None)
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **kw: False)
    monkeypatch.delenv("UPSTASH_REDIS_REST_URL", raising=False)
    monkeypatch.delenv("UPSTASH_REDIS_REST_TOKEN", raising=False)

    with pytest.raises(
        RuntimeError, match="UPSTASH_REDIS_REST_URL.*UPSTASH_REDIS_REST_TOKEN"
    ):
        worker.get_redis()
    assert worker.redis is None


def test_lazy_init_initializes_once_and_caches_per_module(monkeypatch):
    calls = []

    def fake_from_env():
        client = object()
        calls.append(client)
        return client

    monkeypatch.setattr(main, "redis", None)
    monkeypatch.setattr(worker, "redis", None)
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **kw: False)
    monkeypatch.setattr(upstash_redis.Redis, "from_env", staticmethod(fake_from_env))
    monkeypatch.setenv("UPSTASH_REDIS_REST_URL", "https://offline-test.invalid")
    monkeypatch.setenv("UPSTASH_REDIS_REST_TOKEN", "offline-test-token")

    m1 = main.get_redis()
    m2 = main.get_redis()
    assert m1 is m2
    assert len(calls) == 1

    w1 = worker.get_redis()
    w2 = worker.get_redis()
    assert w1 is w2
    assert len(calls) == 2
    assert w1 is not m1


def test_repeated_imports_and_reloads_do_not_initialize_redis(tmp_path):
    code = (
        "import importlib, upstash_redis; "
        "calls = []; "
        "upstash_redis.Redis.from_env = staticmethod(lambda: calls.append(1)); "
        "import main; from workers import worker; "
        "import main as main_again; from workers import worker as worker_again; "
        "assert main_again.redis is None and worker_again.redis is None; "
        "importlib.reload(main); importlib.reload(worker); "
        "assert main.redis is None and worker.redis is None; "
        "assert calls == []; "
        "print('ok')"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        cwd=tmp_path,
        env=_clean_env_without_redis(),
        check=True,
    )
    assert proc.stdout.strip() == "ok"


def test_worker_get_redis_thread_safe_single_init(monkeypatch):
    calls = []
    calls_lock = threading.Lock()
    barrier = threading.Barrier(6)

    def slow_from_env():
        time.sleep(0.02)
        client = object()
        with calls_lock:
            calls.append(client)
        return client

    monkeypatch.setattr(worker, "redis", None)
    monkeypatch.setattr(dotenv, "load_dotenv", lambda *a, **kw: False)
    monkeypatch.setattr(upstash_redis.Redis, "from_env", staticmethod(slow_from_env))
    monkeypatch.setenv("UPSTASH_REDIS_REST_URL", "https://offline-test.invalid")
    monkeypatch.setenv("UPSTASH_REDIS_REST_TOKEN", "offline-test-token")

    def acquire(_):
        barrier.wait()
        return worker.get_redis()

    with ThreadPoolExecutor(max_workers=6) as executor:
        results = list(executor.map(acquire, range(6)))

    assert len(calls) == 1
    assert all(r is calls[0] for r in results)


def test_fakeredis_fixture_keeps_tests_isolated(use_fake_redis, monkeypatch):
    monkeypatch.setattr(
        upstash_redis.Redis,
        "from_env",
        staticmethod(lambda: (_ for _ in ()).throw(AssertionError("should not call"))),
    )
    assert main.get_redis() is use_fake_redis
    assert worker.get_redis() is use_fake_redis
