import asyncio
import gc
import socket
from datetime import datetime, timezone

import pytest

from lightbus.transports.redis.connection import (
    KEEPALIVE_OPTIONS,
    SentinelConnection,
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
        (redis.ResponseError("NOREPLICAS Not enough good replicas to write."), True),
        (
            redis.ResponseError(
                "Command # 1 (XACK s g 1-0) of pipeline caused error: NOREPLICAS Not enough"
            ),
            True,
        ),
        (
            # The parentheses are from redis-py 4.6
            redis.ResponseError(
                "Command # 1 (XACK s g 1-0) of pipeline caused error: ('NOREPLICAS Not enough',)"
            ),
            True,
        ),
        (
            redis.ResponseError(
                "Command # 1 (SET a NOREPLICAS) of pipeline caused error: WRONGTYPE Operation"
            ),
            False,
        ),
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
        ("redis+sentinel://one, two:1?primary=main", [("one", 26379), ("two", 1)], {}),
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
        "redis://:hidden-word\u2100@one:6379/0",
        "redis+sentinel://:hidden-word@one,,two/0?primary=main",
        "redis+sentinel://:hidden-word@/0?primary=main",
        "rediss+sentinel://:hidden-word@one:26379/0?primary=main",
        "redis+sentinel://:hidden-word@one:26379/0?primary=main&ssl=true",
    ],
)
def test_password_is_not_in_the_error_about_the_url(url):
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


@pytest.fixture
async def sentinels(monkeypatch):
    """They have fixed answers, and note in `asked` who was asked"""
    sentinels = Sentinels([("gone", 1), ("one", 1), ("many", 1), ("10.0.0.9", 1)], primary="main")
    sentinels.names = {"one": ["10.0.0.3"], "many": ["10.0.0.1", "10.0.0.2"]}
    sentinels.answers = {"10.0.0.2": "right", "10.0.0.9": "right"}
    sentinels.asked = []

    async def getaddrinfo(host, port, **_):
        if host not in sentinels.names:
            raise socket.gaierror(-2, "Name or service not known")
        return [(None, None, None, "", (ip, port)) for ip in sentinels.names[host]]

    async def ask(host, port):
        sentinels.asked.append(host)
        if host == "10.0.0.1":
            raise ConnectionRefusedError()
        answer = sentinels.answers.get(host)
        return answer and [answer.encode(), b"6379"]

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", getaddrinfo)
    monkeypatch.setattr(sentinels, "_ask", ask)
    return sentinels


@pytest.mark.asyncio
async def test_sentinels_which_failed_come_last(sentinels):
    """A name can lead to several. It is looked up again each time, as the addresses can change."""
    assert await sentinels.find_primary() == (("10.0.0.2", 1), ("right", 6379))
    assert sentinels.asked == ["10.0.0.3", "10.0.0.1", "10.0.0.2"]

    sentinels.asked.clear()
    assert await sentinels.find_primary() == (("10.0.0.2", 1), ("right", 6379))
    assert sentinels.asked == ["10.0.0.2"]

    sentinels.asked.clear()
    sentinels.names["many"] = ["10.0.0.4"]
    assert await sentinels.find_primary() == (("10.0.0.9", 1), ("right", 6379))
    assert sentinels.asked == ["10.0.0.4", "10.0.0.9"]


@pytest.mark.asyncio
async def test_no_sentinel_knows_the_primary(sentinels):
    sentinels.answers.clear()
    with pytest.raises(redis.ConnectionError) as e:
        await sentinels.find_primary()
    assert "10.0.0.3:1 does not know this name" in str(e.value)
    assert "10.0.0.1:1 failed (ConnectionRefusedError())" in str(e.value)
    assert "gone was not found" in str(e.value)


@pytest.mark.asyncio
async def test_sentinel_which_is_cut_off(sentinels, redis_server_config):
    """It goes on naming the former primary. So the next attempt has to ask another one."""
    host, port = redis_server_config["address"]
    sentinels.answers = {"10.0.0.3": "127.0.0.254", "10.0.0.2": host}
    ask = sentinels._ask

    async def ask_with_port(*sentinel):
        answer = await ask(*sentinel)
        return answer and [answer[0], b"1" if answer[0] == b"127.0.0.254" else str(port).encode()]

    sentinels._ask = ask_with_port
    client = create_redis_client(sentinels, timeout=1)
    with pytest.raises((OSError, redis.ConnectionError)):
        await client.ping()
    assert sentinels.asked == ["10.0.0.3"]
    assert await client.ping()
    assert sentinels.asked == ["10.0.0.3", "10.0.0.1", "10.0.0.2"]


def client_of_primary(monkeypatch, host, port):
    async def find_primary(self):
        return ("one", 1), (host, port)

    monkeypatch.setattr(Sentinels, "find_primary", find_primary)
    return create_redis_client(Sentinels([("one", 1)], primary="main"), timeout=0.3)


@pytest.mark.asyncio
async def test_unchecked_connection_is_never_used(monkeypatch, redis_server_config):
    """Also not at the second attempt, when it is already there"""
    client = client_of_primary(monkeypatch, *redis_server_config["address"])

    async def log_in(self):
        await self.on_connect()
        raise redis.ResponseError("NOPERM")

    with monkeypatch.context() as m:
        m.setattr(SentinelConnection, "_log_in", log_in)
        for _ in range(2):
            with pytest.raises(redis.ResponseError):
                await client.ping()
    assert await client.ping()


@pytest.mark.asyncio
async def test_primary_accepts_connections_but_never_answers(monkeypatch):
    with socket.create_server(("127.0.0.1", 0)) as silent:
        client = client_of_primary(monkeypatch, *silent.getsockname())
        with pytest.raises(redis.TimeoutError, match="does not answer"):
            await asyncio.wait_for(client.ping(), 5)
        # It is free again
        assert not client.connection_pool._in_use_connections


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
