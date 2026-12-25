import asyncio
import gc
import socket
from datetime import datetime, timezone

import pytest

from lightbus.transports.redis.connection import (
    KEEPALIVE_OPTIONS,
    Sentinels,
    TCPConnection,
    TLSConnection,
    UnixSocketConnection,
    create_redis_client,
    parse_redis_url,
    wait_for_answer,
)
import redis

from lightbus.transports.redis.utilities import (
    Reconnect,
    is_temporary,
    redis_stream_id_subtract_one,
    redis_steam_id_to_datetime,
    datetime_to_redis_steam_id,
    redis_stream_id_add_one,
)

pytestmark = pytest.mark.unit


def test_redis_stream_id_subtract_one():
    assert redis_stream_id_subtract_one("1514028809812-0") == "1514028809811-18446744073709551615"
    assert redis_stream_id_subtract_one("1514028809812-10") == "1514028809812-9"
    assert redis_stream_id_subtract_one("0000000000000-0") == "0000000000000-0"


def test_redis_stream_id_add_one():
    assert redis_stream_id_add_one("1514028809812-0") == "1514028809812-1"
    assert redis_stream_id_add_one("1514028809812-10") == "1514028809812-11"
    assert redis_stream_id_add_one("0000000000000-0") == "0000000000000-1"


def test_redis_steam_id_to_datetime():
    assert redis_steam_id_to_datetime("0000000000000-0") == datetime(
        1970, 1, 1, 0, 0, tzinfo=timezone.utc
    )
    assert redis_steam_id_to_datetime("0000000000000-1") == datetime(
        1970, 1, 1, 0, 0, 0, 1, tzinfo=timezone.utc
    )
    assert redis_steam_id_to_datetime("1514028809812-10") == datetime(
        2017, 12, 23, 11, 33, 29, 812_010, tzinfo=timezone.utc
    )
    assert redis_steam_id_to_datetime(b"0000000000000-0") == datetime(
        1970, 1, 1, 0, 0, tzinfo=timezone.utc
    )


def test_redis_steam_id_to_datetime_large_sequence():
    """Redis counts on within one millisecond after its clock went back"""
    assert redis_steam_id_to_datetime("0000000000999-18446744073709551615") == datetime(
        1970, 1, 1, 0, 0, 0, 999_999, tzinfo=timezone.utc
    )


def test_datetime_to_redis_steam_id():
    assert (
        datetime_to_redis_steam_id(datetime(1970, 1, 1, 0, 0, tzinfo=timezone.utc))
        == "0000000000000-0"
    )
    # Microseconds don't get added on as the sequence number
    assert (
        datetime_to_redis_steam_id(datetime(1970, 1, 1, 0, 0, 0, 99, tzinfo=timezone.utc))
        == "0000000000000-0"
    )
    assert (
        datetime_to_redis_steam_id(datetime(2017, 12, 23, 11, 33, 29, 812_010, tzinfo=timezone.utc))
        == "1514028809812-0"
    )


@pytest.mark.parametrize(
    "error,expected",
    [
        (redis.ConnectionError(), True),
        (redis.TimeoutError(), True),
        (redis.BusyLoadingError(), True),
        (redis.ReadOnlyError(), True),
        (redis.ResponseError("UNBLOCKED force unblock from blocking operation"), True),
        (redis.ResponseError("UNBLOCKED the stream key no longer exists"), False),
        (ConnectionRefusedError(), True),
        (OSError("Multiple exceptions"), True),
        (socket.gaierror(-3, "Temporary failure in name resolution"), True),
        (asyncio.TimeoutError(), True),
        (redis.AuthenticationError(), False),
        (redis.ResponseError("NOGROUP No such key"), False),
        (ValueError(), False),
    ],
)
def test_is_temporary(error, expected):
    assert is_temporary(error) == expected


@pytest.mark.asyncio
async def test_reconnect_delays(monkeypatch, caplog):
    """They grow up to a limit, are random, and start afresh after a success"""

    async def delays(reconnect):
        caplog.clear()
        for _ in range(8):
            await reconnect.wait(ConnectionRefusedError())
        return [float(r.getMessage().split(" in ")[1].split()[0]) for r in caplog.records]

    now = 0.0

    async def sleep(seconds):
        nonlocal now
        now += seconds

    monkeypatch.setattr("lightbus.transports.redis.utilities.asyncio.sleep", sleep)
    monkeypatch.setattr("lightbus.transports.redis.utilities.time.monotonic", lambda: now)
    reconnects = [Reconnect("testing", delay=5) for _ in range(20)]
    all_delays = [await delays(r) for r in reconnects]
    limits = [5, 10, 20, 30, 30, 30, 30, 30]
    for one in all_delays:
        assert all(limit * 0.2 - 0.1 <= d <= limit for d, limit in zip(one, limits))
    assert len({one[0] for one in all_delays}) > 5

    reconnects[0].succeeded()
    assert (await delays(reconnects[0]))[0] <= 5


@pytest.mark.asyncio
async def test_reconnect_raises_other_errors():
    with pytest.raises(redis.AuthenticationError):
        await Reconnect("testing", delay=5).wait(redis.AuthenticationError())


@pytest.mark.parametrize("ssl", ["yes", "1", "True"])
def test_url_with_invalid_ssl(ssl):
    """The connection must not silently do without encryption"""
    with pytest.raises(ValueError):
        parse_redis_url(f"redis://localhost/0?ssl={ssl}")


@pytest.mark.parametrize(
    "url,addresses,options",
    [
        ("redis+sentinel://one?primary=main", [("one", 26379)], {}),
        (
            "redis+sentinel://:word@one,two:5000/3?primary=main&timeout=1.5",
            [("one", 26379), ("two", 5000)],
            {"db": 3, "password": "word", "timeout": 1.5},
        ),
    ],
)
def test_sentinel_url(url, addresses, options):
    sentinels, actual_options = parse_redis_url(url)
    assert (sentinels.addresses, sentinels.primary) == (addresses, "main")
    assert actual_options == options


@pytest.mark.parametrize(
    "url",
    [
        "redis+sentinel://:hidden-word@one:26379/0",
        "redis+sentinel://:hidden-word@one:26379/0?primary=",
        "redis+sentinel://:hidden-word@one:port/0?primary=main",
        "rediss+sentinel://:hidden-word@one:26379/0?primary=main",
        "redis+sentinel://:hidden-word@one:26379/0?primary=main&ssl=true",
    ],
)
def test_invalid_sentinel_url(url):
    with pytest.raises(ValueError) as e:
        create_redis_client(url)
    assert "hidden-word" not in str(e.value)


TCP = dict(socket_keepalive=True, socket_keepalive_options=KEEPALIVE_OPTIONS)


@pytest.mark.parametrize(
    "url,connection_class,expected",
    [
        ("redis://one", TCPConnection, dict(host="one", port=6379, **TCP)),
        ("redis://one:1/3?timeout=2", TCPConnection, dict(host="one", port=1, db=3, **TCP)),
        ("redis://:word@one", TCPConnection, dict(host="one", port=6379, password="word", **TCP)),
        ("rediss://one", TLSConnection, dict(host="one", port=6379, ssl=None, **TCP)),
        ("unix:///one?db=3", UnixSocketConnection, dict(path="/one", db=3)),
        ("/one", UnixSocketConnection, dict(path="/one")),
    ],
)
def test_connection_without_sentinel(url, connection_class, expected):
    pool = create_redis_client(url).connection_pool
    assert pool.connection_class is connection_class
    timeout = 2 if "timeout" in url else None
    expected = {**dict(db=0, password=None, socket_connect_timeout=timeout), **expected}
    ours = {*expected, "host", "port", "path", "ssl", "sentinels", "socket_timeout"}
    actual = {k: v for k, v in pool.connection_kwargs.items() if k in ours}
    assert actual == {"socket_timeout": None, **expected}


@pytest.mark.asyncio
async def test_name_which_leads_to_several_sentinels(monkeypatch):
    """Each one is asked. The name is looked up again each time, as the addresses can change."""
    names = {"many": ["10.0.0.1", "10.0.0.2"], "one": ["10.0.0.3"]}
    asked = []

    async def getaddrinfo(host, port, **_):
        if host not in names:
            raise socket.gaierror(-2, "Name or service not known")
        return [(None, None, None, "", (ip, port)) for ip in names[host]]

    async def ask(host, port):
        asked.append(host)
        if host == "10.0.0.1":
            raise ConnectionRefusedError()
        return None if host == "10.0.0.3" else [b"primary.example", b"6379"]

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", getaddrinfo)
    sentinels = Sentinels([("gone", 1), ("one", 1), ("many", 1)], primary="main")
    monkeypatch.setattr(sentinels, "_ask", ask)
    assert await sentinels.find_primary() == ("primary.example", 6379)
    assert asked == ["10.0.0.3", "10.0.0.1", "10.0.0.2"]

    asked.clear()
    names["many"] = ["10.0.0.4"]
    assert await sentinels.find_primary() == ("primary.example", 6379)
    assert asked == ["10.0.0.4"], "The name which worked must come first"

    del names["many"]
    with pytest.raises(redis.ConnectionError) as e:
        await sentinels.find_primary()
    assert "10.0.0.3:1 does not know this name" in str(e.value)
    assert "gone was not found" in str(e.value)


@pytest.mark.asyncio
async def test_wait_for_answer_leaves_no_errors_behind():
    """Asyncio would log them when the task is deleted"""
    messages = []
    asyncio.get_running_loop().set_exception_handler(lambda _, c: messages.append(c["message"]))

    async def fail(at_once):
        try:
            await asyncio.sleep(0 if at_once else 100)
        finally:
            raise ConnectionError()

    for at_once in (True, False):
        task = asyncio.ensure_future(wait_for_answer(fail(at_once), timeout=5))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises((asyncio.CancelledError, ConnectionError)):
            await task

    gc.collect()
    await asyncio.sleep(0)
    assert not messages
