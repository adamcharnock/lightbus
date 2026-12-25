"""Connections to Redis, made with the redis-py library"""

import asyncio
import logging
import socket
import time
from contextlib import suppress
from contextvars import ContextVar
from ipaddress import ip_address
from ssl import SSLContext
from types import SimpleNamespace
from typing import Awaitable, List, Optional, Tuple, Type, Union
from urllib.parse import parse_qsl, urlparse

import redis
from redis.asyncio import ConnectionPool, Redis
from redis.asyncio.connection import Connection, SSLConnection, UnixDomainSocketConnection

from lightbus.utilities.async_tools import wait_for

logger = logging.getLogger("lightbus.transports.redis")

# In seconds. A worker asks Redis to wait for new events and calls for `MAX_BLOCK_TIME`, and then asks
# again. So it always gets an answer in good time, unless the connection has died without notice.
MAX_BLOCK_TIME = 3
# Docker kills a process ten seconds after it has asked it to stop. Before that, a worker has to notice
# that its last command gets no answer. `TIME_TO_READ` comes on top.
RESPONSE_TIMEOUT = 7
# A connection which sends more slowly than this counts as dead
LOWEST_BYTES_PER_SECOND = 100_000
# Time to read an answer which arrived while this process stood still
TIME_TO_READ = 1
# How long one Sentinel may take to connect, and to answer, before the next one is asked
SENTINEL_TIMEOUT = 1
# With Sentinel, the default limit for connecting to Redis, and then for its first answer. Until the
# failover is done, Sentinel gives the address of a primary which may be gone, and may never answer.
PRIMARY_CONNECT_TIMEOUT = 5

# With these, the operating system notices a dead connection. The times are in seconds, except for
# the last one, which limits in milliseconds how long sent data may remain unconfirmed.
KEEPALIVE_OPTIONS = {
    getattr(socket, name): value
    for name, value in (
        ("TCP_KEEPIDLE", 15),
        ("TCP_KEEPINTVL", 5),
        ("TCP_KEEPCNT", 3),
        ("TCP_USER_TIMEOUT", 30_000),
    )
    if hasattr(socket, name)
}

# Later versions of redis-py may prefer version 3 of the protocol. Older ones only know 2.
PROTOCOL = {"protocol": 2} if redis.VERSION[0] >= 5 else {}

# The connections which are used within wait_for_answer()
_connections_in_use: ContextVar[Optional[List["ConnectionMixin"]]] = ContextVar(
    "connections_in_use", default=None
)


class Sentinels:
    """The servers of Redis Sentinel, which know the address of the present primary"""

    def __init__(self, addresses: List[Tuple[str, int]], primary: str):
        self.addresses = addresses
        self.primary = primary
        # When each Sentinel last failed, or gave an address which did not lead to the primary
        self._failed_at = {}

    def __str__(self):
        return "redis+sentinel://" + ",".join(f"{host}:{port}" for host, port in self.addresses)

    async def find_primary(self) -> Tuple[Tuple[str, int], Tuple[str, int]]:
        """Get the address of the Sentinel which answered, and that of the primary

        Those which have failed come last, the latest at the very end. So a dead Sentinel costs time
        only once, and one which is cut off from the others does not mislead us again and again.
        """
        problems = []
        failed_before = []
        for host, port in self.addresses:
            try:
                sentinels = await self._look_up(host, port)
            except OSError as e:
                problems.append(f"{host} was not found ({e!r})")
                continue
            for sentinel in sentinels:
                if sentinel in self._failed_at:
                    failed_before.append(sentinel)
                elif address := await self._try_to_ask(sentinel, problems):
                    return sentinel, address
        for sentinel in sorted(failed_before, key=self._failed_at.get):
            if address := await self._try_to_ask(sentinel, problems):
                return sentinel, address
        raise redis.ConnectionError(
            f"No Sentinel gave the address of the primary '{self.primary}': {', '.join(problems)}"
        )

    def has_failed(self, sentinel: Tuple[str, int]):
        self._failed_at[sentinel] = time.monotonic()

    async def _look_up(self, host: str, port: int) -> List[Tuple[str, int]]:
        """Get all addresses behind this name, as it may stand for several Sentinels"""
        with suppress(ValueError):
            ip_address(host)
            return [(host, port)]
        found = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
        return [address[:2] for *_, address in found]

    async def _try_to_ask(self, sentinel, problems: List[str]) -> Optional[Tuple[str, int]]:
        name = "{}:{}".format(*sentinel)
        try:
            answer = await self._ask(*sentinel)
        except (redis.RedisError, OSError, asyncio.TimeoutError) as e:
            problems.append(f"{name} failed ({e!r})")
        else:
            if answer:
                return answer[0].decode("utf8"), int(answer[1])
            problems.append(f"{name} does not know this name")
        self.has_failed(sentinel)
        return None

    async def _ask(self, host: str, port: int) -> Optional[list]:
        # The password is that of Redis, so it is not sent to Sentinel
        connection = Connection(
            host=host,
            port=port,
            socket_connect_timeout=SENTINEL_TIMEOUT,
            socket_timeout=SENTINEL_TIMEOUT,
            **PROTOCOL,
        )
        try:
            await connection.connect()
            # The older name of the command, as Redis only knows this one
            await connection.send_command("SENTINEL", "GET-MASTER-ADDR-BY-NAME", self.primary)
            return await connection.read_response()
        finally:
            await connection.disconnect()


# Either (host, port), or the path of a unix socket, or those who know the address
Address = Union[Tuple[str, int], str, Sentinels]


class RedisConnectionPool(ConnectionPool):
    """A pool of connections. Whoever asks for one while all are in use will wait.

    We do not use the BlockingConnectionPool of redis-py for this. In version 5.0 it blocks for
    ever once a connection cannot be made.
    """

    def __init__(self, *, max_connections: int, **kwargs):
        super().__init__(max_connections=max_connections, **kwargs)
        self._free = asyncio.Semaphore(max_connections)
        self._handed_out = set()
        self._failover_noticed_at = 0.0

    async def get_connection(self, *args, **kwargs):
        if self._free.locked():
            logger.critical(
                "Redis pool has reached maximum size. It is possible that this will recover "
                "normally, you may have more event listeners than connections available to the "
                "Redis pool. You can increase the redis pool size by specifying the `maxsize` "
                "parameter in each of the Redis transport configuration sections. Current maxsize "
                f"is: {self.max_connections}"
            )
        await self._free.acquire()
        try:
            connection = await super().get_connection(*args, **kwargs)
            try:
                await self._reopen_if_useless(connection)
            except BaseException:
                await super().release(connection)
                raise
        except BaseException:
            self._free.release()
            raise
        self._handed_out.add(connection)
        in_use = _connections_in_use.get()
        if in_use is not None:
            in_use.append(connection)
        return connection

    async def _reopen_if_useless(self, connection):
        """Connect again if Redis closed the connection while it was idle, or after a failover

        The checks of redis-py do not always notice the former, and then the next command would fail.
        After a failover, the former primary goes on as a replica and may keep its connections. Only a
        new connection can lead to the present primary.
        """
        # The event loop needs two turns: one to look at the socket, one to pass on what it saw
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        reader = connection._reader  # pylint: disable=protected-access
        is_closed = reader.at_eof() or reader.exception()
        if is_closed or connection.opened_at <= self._failover_noticed_at:
            await connection.disconnect()
            await connection.connect()

    async def release(self, connection):
        try:
            if connection.is_read_only:
                self._failover_noticed_at = time.monotonic()
            await super().release(connection)
        finally:
            if connection in self._handed_out:
                self._handed_out.remove(connection)
                self._free.release()


class NoReplicasError(redis.ResponseError):
    """Redis refused to write, because of its setting `min-replicas-to-write`"""


class ConnectionMixin:
    # Has Redis refused to write?
    is_read_only = False
    opened_at = 0.0
    last_received_at = 0.0

    async def connect(self):
        """Connect, and raise the error of the operating system if that fails

        An error such as ConnectionRefusedError says more than the one of redis-py.
        """
        try:
            await super().connect()
        except (redis.ConnectionError, redis.TimeoutError) as e:
            if isinstance(e.__context__, (OSError, asyncio.TimeoutError)):
                raise e.__context__ from None
            raise

    async def _connect(self):
        """Open the connection. In contrast, connect() is also called when it is already open."""
        await super()._connect()
        self.is_read_only = False
        self.opened_at = time.monotonic()

        # Note when data arrives
        reader = self._reader
        feed_data = reader.feed_data

        def feed_data_and_note_time(data):
            self.last_received_at = time.monotonic()
            feed_data(data)

        reader.feed_data = feed_data_and_note_time

    async def read_response(self, *args, **kwargs):
        try:
            return await super().read_response(*args, **kwargs)
        except redis.ReadOnlyError:
            self.is_read_only = True
            raise
        except redis.ResponseError as e:
            if str(e).startswith("NOREPLICAS"):
                # It may be a primary which was cut off, and has been replaced
                self.is_read_only = True
                # A pipeline of redis-py 6 loses the message, but keeps the type
                raise NoReplicasError(*e.args) from None
            raise


class TCPConnection(ConnectionMixin, Connection):
    pass


class SentinelConnection(TCPConnection):
    """Asks Sentinel for the address of the primary, each time it connects"""

    def __init__(self, *, sentinels: Sentinels, **kwargs):
        # If this function raises an error, redis-py closes the connection. So it is never used unchecked.
        super().__init__(redis_connect_func=SentinelConnection._log_in_and_check, **kwargs)
        self.sentinels = sentinels
        self.asked_sentinel = None

    async def connect(self):
        if self.is_connected:
            return
        self.asked_sentinel = None
        try:
            await super().connect()
        except Exception:
            if self.asked_sentinel:
                self.sentinels.has_failed(self.asked_sentinel)
            raise

    async def _connect(self):
        self.asked_sentinel, (self.host, self.port) = await self.sentinels.find_primary()
        await super()._connect()

    async def read_response(self, *args, **kwargs):
        try:
            return await super().read_response(*args, **kwargs)
        except redis.ResponseError:
            if self.is_read_only:
                # This one may be cut off, together with a former primary
                self.sentinels.has_failed(self.asked_sentinel)
            raise

    async def _log_in_and_check(self):
        """Sentinel may not have noticed yet that the primary has changed, or no longer answers"""
        role = None
        with suppress(asyncio.TimeoutError):
            role = await wait_for(self._log_in(), self.socket_connect_timeout)
        if role is None:
            raise redis.TimeoutError(f"The primary {self.host}:{self.port} does not answer")
        if role != b"master":
            raise redis.ConnectionError(
                f"Sentinel named {self.host}:{self.port} as the primary, but it is a replica"
            )

    async def _log_in(self) -> bytes:
        await self.on_connect()
        await self.send_command("ROLE")
        return (await self.read_response())[0]


class UnixSocketConnection(ConnectionMixin, UnixDomainSocketConnection):
    pass


class TLSConnection(ConnectionMixin, SSLConnection):
    def __init__(self, *, ssl: Optional[SSLContext] = None, **kwargs):
        super().__init__(ssl_check_hostname=True, **kwargs)
        if ssl:
            # Use the SSLContext given by the user
            self.ssl_context = SimpleNamespace(get=lambda: ssl)


def create_redis_client(
    address: Union[Address, list],
    *,
    db: int = None,
    password: str = None,
    ssl: Union[bool, SSLContext, None] = None,
    maxsize: int = 10,
    minsize: int = 1,  # pylint: disable=unused-argument
    timeout: float = None,
) -> Redis:
    """Create a Redis client from the `connection_parameters` of a transport

    The address is a URL, the path of a unix socket, a (host, port) pair, or `Sentinels`. What the
    URL says has priority over the other parameters. The timeout is for connecting only, as Lightbus
    needs commands which wait for as long as it takes. Connections are opened when they are
    needed, so `minsize` has no effect any more.
    """
    if isinstance(address, str):
        address, options = parse_redis_url(address)
        db = options.get("db", db)
        password = options.get("password", password)
        ssl = ssl or options.get("ssl")
        timeout = options.get("timeout", timeout)

    if isinstance(address, str):
        connection = dict(connection_class=UnixSocketConnection, path=address)
    elif isinstance(address, Sentinels):
        if ssl:
            raise ValueError("Encrypted connections are not supported together with Sentinel")
        if timeout is None:
            timeout = PRIMARY_CONNECT_TIMEOUT
        connection = dict(
            connection_class=SentinelConnection,
            sentinels=address,
            socket_keepalive=True,
            socket_keepalive_options=KEEPALIVE_OPTIONS,
        )
    else:
        host, port = address
        connection = dict(
            connection_class=TCPConnection,
            host=host,
            port=port,
            socket_keepalive=True,
            socket_keepalive_options=KEEPALIVE_OPTIONS,
        )
        if ssl:
            context = ssl if isinstance(ssl, SSLContext) else None
            connection.update(connection_class=TLSConnection, ssl=context)

    pool = RedisConnectionPool(
        db=db or 0,
        password=password,
        max_connections=maxsize,
        socket_timeout=None,
        socket_connect_timeout=timeout,
        **PROTOCOL,
        **connection,
    )
    return use_redis_pool(pool)


async def wait_for_answer(answer: Awaitable, timeout: Optional[float]):
    """Raise a TimeoutError if nothing has arrived for `timeout` seconds

    This differs from asyncio.wait_for() in two ways. A large answer may take longer, for as long as
    more of it arrives. And an answer which came while this process stood still is not lost: the time
    is over then, but the answer only has to be read. It can be a call which Redis has handed out to
    nobody else.
    """
    if timeout is None:
        return await answer

    connections = []
    token = _connections_in_use.set(connections)
    task = asyncio.ensure_future(answer)
    _connections_in_use.reset(token)

    started_at = time.monotonic()

    def time_left() -> float:
        last_sign_of_life = max([started_at, *(c.last_received_at for c in connections)])
        return last_sign_of_life + timeout - time.monotonic()

    try:
        while time_left() > 0:
            await asyncio.wait({task}, timeout=time_left())
            if not task.done() and time_left() <= 0:
                await asyncio.wait({task}, timeout=TIME_TO_READ)
            if task.done():
                return task.result()
        raise asyncio.TimeoutError()
    finally:
        if not task.done():
            task.cancel()
            await asyncio.wait({task})
        if not task.cancelled():
            # Asyncio logs errors which nobody has looked at
            task.exception()


class RedisForWorker(Redis):
    """Raises an error if there is no answer in good time, as the worker can try again"""

    async def execute_command(self, *args, **options):
        return await wait_for_answer(super().execute_command(*args, **options), RESPONSE_TIMEOUT)


def use_redis_pool(pool: ConnectionPool, client_class: Type[Redis] = Redis) -> Redis:
    client = client_class(connection_pool=pool)
    # The parsers of redis-py differ between versions, and some fail for events
    # which are still pending but were already removed from the stream
    client.set_response_callback("XREADGROUP", _parse_xreadgroup)
    client.set_response_callback("XCLAIM", _parse_xclaim)
    return client


def parse_redis_url(url: str) -> Tuple[Address, dict]:
    """Split a URL into the address, and the options `db`, `password`, `ssl` and `timeout`

    The user name in a URL is ignored. Anything without a scheme is the path of a unix socket.
    """
    # Not with urlparse() here, as its errors can hold the password
    query = url.partition("#")[0].partition("?")[2]
    if dict(parse_qsl(query)).get("ssl", "true") not in ("true", "false"):
        raise ValueError("The option 'ssl' of a Redis URL must be true or false")
    try:
        return _parse_redis_url(url)
    except ValueError:
        # Leave out the details, as they can hold a part of the password
        raise ValueError(
            "Invalid Redis URL. Expected a form such as redis://:password@host:6379/0, or with "
            "Sentinel redis+sentinel://:password@host-1:26379,host-2:26379/0?primary=name. If the "
            "password contains one of the characters /?#[] then provide it as 'password' in the "
            "connection_parameters instead."
        ) from None


def _parse_redis_url(url: str) -> Tuple[Address, dict]:
    parsed = urlparse(url)
    if parsed.scheme == "":
        return url, {}
    if parsed.scheme not in ("redis", "rediss", "redis+sentinel", "unix"):
        raise ValueError(f"Unsupported scheme in Redis URL: {parsed.scheme}")

    query = dict(parse_qsl(parsed.query))
    options = {}
    db = query.get("db") if parsed.scheme == "unix" else parsed.path[1:] or query.get("db")
    if db:
        options["db"] = int(db)
    if parsed.password or query.get("password"):
        options["password"] = parsed.password or query["password"]
    if parsed.scheme == "rediss" or query.get("ssl") == "true":
        options["ssl"] = True
    if "timeout" in query:
        options["timeout"] = float(query["timeout"])

    if parsed.scheme == "unix":
        return parsed.path, options
    if parsed.scheme == "redis+sentinel":
        if not query.get("primary"):
            raise ValueError("The name of the primary is missing")
        hosts = [urlparse(f"//{h.strip()}") for h in parsed.netloc.rpartition("@")[2].split(",")]
        if not all(h.hostname for h in hosts):
            raise ValueError("The address of a Sentinel is missing")
        addresses = [(h.hostname, h.port or 26379) for h in hosts]
        return Sentinels(addresses, primary=query["primary"]), options
    return (parsed.hostname or "localhost", parsed.port or 6379), options


def _parse_xreadgroup(response, **_) -> list:
    """Make a list of (stream, message id, fields)"""
    if not response:
        return []
    streams = response.items() if isinstance(response, dict) else response
    return [
        (stream, message_id, _parse_fields(fields))
        for stream, messages in streams
        for message_id, fields in messages
    ]


def _parse_xclaim(response, **_) -> list:
    """Make a list of (message id, fields)

    Redis before version 7 returns nil in place of a message which is no longer in the stream
    """
    return [
        (message[0], _parse_fields(message[1])) if message else (None, {}) for message in response
    ]


def _parse_fields(fields: Optional[list]) -> dict:
    fields = fields or []
    return dict(zip(fields[::2], fields[1::2]))
