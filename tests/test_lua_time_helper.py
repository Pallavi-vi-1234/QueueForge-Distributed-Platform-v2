import json
import re
from datetime import datetime, timezone
from unittest.mock import patch

import pytest

import config

ISO_UTC_MICROSECOND_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}\+00:00$"
)


def _eval_with_helper(redis_client, body, keys=None, args=None):
    return redis_client.eval(
        f"{config.LUA_TIME_HELPER}\n{body}",
        keys=keys or [],
        args=args or [],
    )


def test_lua_time_helper_contains_no_forbidden_calls():
    assert "os.date" not in config.LUA_TIME_HELPER
    assert "replicate_commands" not in config.LUA_TIME_HELPER
    assert "string.format('%.6f', ts)" in config.LUA_TIME_HELPER


def test_lua_time_helper_reads_redis_time_exactly_once(use_fake_redis):
    script = f"""
    local time_calls = 0
    local orig_call = redis.call
    redis.call = function(cmd, ...)
        if type(cmd) == 'string' and string.upper(cmd) == 'TIME' then
            time_calls = time_calls + 1
        end
        return orig_call(cmd, ...)
    end

    {config.LUA_TIME_HELPER}

    local t1 = get_redis_time()
    local t2 = get_redis_time()
    local t3 = get_redis_time()

    return {{
        time_calls,
        tostring(t1 == t2 and t2 == t3),
        t1.score,
        t2.score,
        t1.iso,
        t3.iso,
    }}
    """
    result = use_fake_redis.eval(script)
    assert result[0] == 1
    assert result[1] == "true"
    assert result[2] == result[3]
    assert result[4] == result[5]
    assert ISO_UTC_MICROSECOND_RE.match(result[4])


def test_lua_time_helper_converts_unpadded_microseconds_accurately(use_fake_redis):
    with patch("time.time", return_value=1700000000.000042):
        result = _eval_with_helper(
            use_fake_redis,
            """
            local info = get_redis_time()
            return {
                string.format('%.0f', info.sec),
                string.format('%.0f', info.usec),
                info.score,
                info.iso,
            }
            """,
        )

    assert result == [
        "1700000000",
        "42",
        "1700000000.000042",
        "2023-11-14T22:13:20.000042+00:00",
    ]


@pytest.mark.parametrize(
    "dt,usec",
    [
        (datetime(1970, 1, 1, 0, 0, 0, tzinfo=timezone.utc), 0),
        (datetime(1969, 12, 31, 23, 59, 59, tzinfo=timezone.utc), 0),
        (datetime(2000, 2, 29, 23, 59, 59, tzinfo=timezone.utc), 999999),
        (datetime(2000, 3, 1, 0, 0, 0, tzinfo=timezone.utc), 1),
        (datetime(2024, 2, 29, 12, 34, 56, tzinfo=timezone.utc), 42),
        (datetime(2025, 2, 28, 23, 59, 59, tzinfo=timezone.utc), 500000),
        (datetime(2025, 3, 1, 0, 0, 0, tzinfo=timezone.utc), 1),
        (datetime(2026, 12, 31, 23, 59, 59, tzinfo=timezone.utc), 999999),
        (datetime(2027, 1, 1, 0, 0, 0, tzinfo=timezone.utc), 0),
        (datetime(2038, 1, 19, 3, 14, 7, tzinfo=timezone.utc), 999999),
        (datetime(2038, 1, 19, 3, 14, 8, tzinfo=timezone.utc), 0),
        (datetime(2100, 2, 28, 23, 59, 59, tzinfo=timezone.utc), 0),
        (datetime(2100, 3, 1, 0, 0, 0, tzinfo=timezone.utc), 0),
        (datetime(2400, 2, 29, 0, 0, 0, tzinfo=timezone.utc), 0),
    ],
)
def test_lua_format_iso_utc_matches_python_across_date_boundaries(
    use_fake_redis, dt, usec
):
    sec = int(dt.timestamp())
    expected = dt.replace(microsecond=usec).isoformat(timespec="microseconds")

    actual = _eval_with_helper(
        use_fake_redis,
        "return format_iso_utc(tonumber(ARGV[1]), tonumber(ARGV[2]))",
        args=[str(sec), str(usec)],
    )

    assert actual == expected
    assert ISO_UTC_MICROSECOND_RE.match(actual)
    assert len(actual) == 32


def test_lua_format_iso_utc_normalizes_microsecond_carry_and_borrow(use_fake_redis):
    carry = _eval_with_helper(
        use_fake_redis,
        "return format_iso_utc(tonumber(ARGV[1]), tonumber(ARGV[2]))",
        args=["0", "1000005"],
    )
    borrow = _eval_with_helper(
        use_fake_redis,
        "return format_iso_utc(tonumber(ARGV[1]), tonumber(ARGV[2]))",
        args=["1", "-1"],
    )
    assert carry == "1970-01-01T00:00:01.000005+00:00"
    assert borrow == "1970-01-01T00:00:00.999999+00:00"


def test_lua_iso_timestamps_sort_lexicographically_even_at_whole_seconds(
    use_fake_redis,
):
    base_sec = int(datetime(2026, 6, 15, 12, 0, 0, tzinfo=timezone.utc).timestamp())
    formatted = _eval_with_helper(
        use_fake_redis,
        """
        local s = tonumber(ARGV[1])
        return {
            format_iso_utc(s, 0),
            format_iso_utc(s, 1),
            format_iso_utc(s, 500000),
            format_iso_utc(s + 1, 0),
        }
        """,
        args=[str(base_sec)],
    )
    assert formatted == sorted(formatted)
    assert formatted[0].endswith(".000000+00:00")
    assert formatted[1].endswith(".000001+00:00")


def test_lua_time_helper_sorted_set_microsecond_boundary(use_fake_redis):
    with patch("time.time", return_value=1798640734.780058):
        result = _eval_with_helper(
            use_fake_redis,
            """
            local info = get_redis_time()
            local future_score = format_score(info.now + 0.000001)
            redis.call('ZADD', KEYS[1], info.score, 'due', future_score, 'plus-1us')
            local hits = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', info.score)
            local future_hits = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', future_score)
            return {info.score, future_score, #hits, hits[1] or '', #future_hits}
            """,
            keys=["test:zbound"],
        )

    assert result == ["1798640734.780058", "1798640734.780059", 1, "due", 2]


def test_lua_time_helper_combines_safely_with_writes(use_fake_redis):
    with patch("time.time", return_value=1798640734.987654):
        raw_doc = _eval_with_helper(
            use_fake_redis,
            """
            local info = get_redis_time()
            local lease_until = info.now + 300.0
            local doc = cjson.encode({
                created_at = info.iso,
                updated_at = info.iso,
                lease_expires_at = lease_until,
            })
            redis.call('SET', KEYS[1], doc)
            redis.call('ZADD', KEYS[2], format_score(lease_until), 'job-1')
            redis.call('LPUSH', KEYS[3], 'job-1')
            return doc
            """,
            keys=["test:job:1", "test:leases", "test:jobs"],
        )

    doc = json.loads(raw_doc)
    assert doc["created_at"] == "2026-12-30T14:25:34.987654+00:00"
    assert doc["updated_at"] == doc["created_at"]
    assert doc["lease_expires_at"] == pytest.approx(1798641034.987654, abs=1e-6)
    assert use_fake_redis.get("test:job:1") == raw_doc
    assert use_fake_redis.zscore("test:leases", "job-1") == pytest.approx(
        1798641034.987654, abs=1e-6
    )
    assert use_fake_redis.lrange("test:jobs", 0, -1) == ["job-1"]


def test_lua_time_helper_fails_loudly_on_invalid_redis_time(use_fake_redis):
    script = f"""
    local orig_call = redis.call
    redis.call = function(cmd, ...)
        if type(cmd) == 'string' and string.upper(cmd) == 'TIME' then
            return {{'not-a-number', '0'}}
        end
        return orig_call(cmd, ...)
    end
    {config.LUA_TIME_HELPER}
    return get_redis_time().iso
    """
    with pytest.raises(Exception, match="invalid numeric values"):
        use_fake_redis.eval(script)
