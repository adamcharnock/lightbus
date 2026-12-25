import asyncio
import logging
import random
import time
from datetime import datetime, timezone
from typing import Optional, Mapping

import redis
from redis.asyncio import ConnectionPool, Redis

from lightbus.transports.base import EventMessage
from lightbus.exceptions import LightbusException, TransportIsClosed
from lightbus.transports.redis.connection import (
    RedisForWorker,
    create_redis_client,
    use_redis_pool,
    wait_for_answer,
)
from lightbus.utilities.frozendict import frozendict
from lightbus.utilities.human import without_password
from lightbus.utilities.worker_tasks import is_stopping

logger = logging.getLogger("lightbus.transports.redis")


# An ID of a Redis stream is "<milliseconds>-<sequence>"
MAX_SEQUENCE = 2**64 - 1


def redis_stream_id_subtract_one(message_id):
    """Subtract one from the message ID

    This is useful when we need to xread() events inclusive of the given ID,
    rather than exclusive of the given ID (which is the sensible default).
    Only use when one can tolerate an exceptionally slim risk of grabbing extra events.
    """
    milliseconds, n = map(int, message_id.split("-"))
    if n > 0:
        n = n - 1
    elif milliseconds > 0:
        milliseconds = milliseconds - 1
        n = MAX_SEQUENCE
    else:
        # message_id is '0000000000000-0'. Subtracting one
        # from this is neither possible, desirable or useful.
        return message_id
    return "{:13d}-{}".format(milliseconds, n)


def redis_stream_id_add_one(message_id):
    """Add one to the message ID

    This is useful when we need to xrange() events exclusive of the given ID,
    rather than inclusive of the given ID (which is the sensible default).
    There is no chance of missing events with this method.
    """
    milliseconds, n = map(int, message_id.split("-"))
    return f"{milliseconds:013d}-{n + 1}"


def normalise_since_value(since):
    """Take a 'since' value and normalise it to be a redis message ID"""
    if not since:
        return "$"
    elif hasattr(since, "timestamp"):  # datetime
        # Create message ID: "<milliseconds-timestamp>-<sequence-number>"
        return datetime_to_redis_steam_id(since)
    else:
        return since


def redis_steam_id_to_datetime(message_id):
    if isinstance(message_id, bytes):
        message_id = message_id.decode("utf8")
    milliseconds, seq = map(int, message_id.split("-"))
    # Treat the sequence value as additional microseconds to ensure correct sequencing
    microseconds = (milliseconds % 1000 * 1000) + min(seq, 999)
    return datetime.fromtimestamp(milliseconds // 1000, tz=timezone.utc).replace(
        microsecond=microseconds
    )


def datetime_to_redis_steam_id(dt: datetime) -> str:
    timestamp = round(dt.timestamp() * 1000)
    # We ignore microseconds here as using them in the sequence
    # number would make the sequence number non-sequential
    return f"{timestamp:013d}-0"


class InvalidRedisPool(LightbusException):
    pass


class RedisEventMessage(EventMessage):
    def __init__(self, *, stream: str, native_id: str, consumer_group: Optional[str], **kwargs):
        super(RedisEventMessage, self).__init__(**kwargs)
        self.stream = stream
        self.native_id = native_id
        self.consumer_group = consumer_group

    @property
    def datetime(self):
        return redis_steam_id_to_datetime(self.native_id)

    def get_metadata(self) -> dict:
        metadata = super().get_metadata()
        metadata["stream"] = self.stream
        metadata["native_id"] = self.native_id
        metadata["consumer_group"] = self.consumer_group
        return metadata


class RedisTransportMixin:
    connection_parameters: dict = {"address": "redis://localhost:6379", "maxsize": 100}
    _redis_pool = None
    _redis_for_worker = None

    def set_redis_pool(
        self,
        redis_pool: Optional[Redis],
        url: str = None,
        connection_parameters: Mapping = frozendict(),
    ):
        self._redis_pool = None
        self._redis_for_worker = None
        self._closed = False

        if not redis_pool:
            # Connect lazily using the provided parameters

            self.connection_parameters = self.connection_parameters.copy()
            self.connection_parameters.update(connection_parameters)
            if url:
                self.connection_parameters["address"] = url
        else:
            # Use the provided connection

            pool = redis_pool.connection_pool if isinstance(redis_pool, Redis) else redis_pool
            if not isinstance(pool, ConnectionPool):
                raise InvalidRedisPool(
                    f"Invalid Redis connection provided: {type(redis_pool)}. Provide an instance of "
                    "redis.asyncio.Redis or redis.asyncio.ConnectionPool."
                )
            if isinstance(redis_pool, Redis) and redis_pool.single_connection_client:
                raise InvalidRedisPool(
                    "The provided redis client uses a single connection, rather than a "
                    "pool of connections. This will lead to lightbus deadlocks and is unsupported."
                )

            parameters = pool.connection_kwargs
            self.connection_parameters = dict(
                address=parameters.get("sentinels")
                or parameters.get("path")
                or (parameters.get("host", "localhost"), parameters.get("port", 6379)),
                db=parameters.get("db"),
                password=parameters.get("password"),
                maxsize=pool.max_connections,
            )
            self._redis_pool = use_redis_pool(pool)

    async def connection_manager(self) -> Redis:
        """Get the Redis client. It takes a connection from its pool for each command."""
        if self._closed:
            # This was first caught when the state plugin tried to send a
            # message to the bus on upon the after_worker_stopped stopped event.
            raise TransportIsClosed(
                "Transport has been closed. Connection to Redis is no longer available."
            )

        if not self._redis_pool:
            self._redis_pool = create_redis_client(**self.connection_parameters)
        return self._redis_pool

    async def connection_for_worker(self) -> Redis:
        """As above, but a connection which died without notice raises a TimeoutError"""
        redis_client = await self.connection_manager()
        if not self._redis_for_worker:
            self._redis_for_worker = use_redis_pool(redis_client.connection_pool, RedisForWorker)
        return self._redis_for_worker

    async def close(self):
        self._closed = True
        if self._redis_pool:
            await self._close_redis_pool()

    async def _close_redis_pool(self):
        await self._redis_pool.connection_pool.disconnect()
        del self._redis_pool

    def __str__(self):
        if self._redis_pool:
            parameters = self._redis_pool.connection_pool.connection_kwargs
            if parameters.get("sentinels"):
                sentinels = parameters["sentinels"]
                return f"{sentinels}/{parameters.get('db') or 0}?primary={sentinels.primary}"
            host, port = parameters.get("host", "localhost"), parameters.get("port", 6379)
            address = parameters.get("path") or f"{host}:{port}"
            return f"redis://{address}/{parameters.get('db') or 0}"
        else:
            return without_password(str(self.connection_parameters.get("address", "Unknown URL")))


def is_temporary(error: Exception) -> bool:
    """Is this a failure of Redis or the network, which may be over at the next attempt?"""
    if isinstance(error, redis.AuthenticationError):
        # For redis-py this is a connection error too, but trying again will not help
        return False
    if isinstance(error, redis.ResponseError):
        # After a failover, the former primary refuses to write and ends the commands which wait.
        # Redis 7.0 also ends them if the stream was deleted. Other versions say NOGROUP then.
        # That is not temporary: a new group would miss the events which were sent in between.
        # With `min-replicas-to-write`, Redis refuses to write while it misses its replicas.
        # For a pipeline, redis-py puts the command in front of the message.
        message = str(error).rpartition(" of pipeline caused error: ")[2].lstrip("('")
        return (
            isinstance(error, (redis.ReadOnlyError, redis.exceptions.MasterDownError))
            or message.startswith("NOREPLICAS")
            or (str(error).startswith("UNBLOCKED") and "key no longer exists" not in str(error))
        )
    return isinstance(
        error, (redis.ConnectionError, redis.TimeoutError, OSError, asyncio.TimeoutError)
    )


class Reconnect:
    """Waits before the next attempt, after a temporary failure

    The delay grows, so that a long outage does not fill the log. It is also random, so that
    not all workers come back at the same moment.
    """

    MAX_GROWTH = 6

    def __init__(self, action: str, delay: float):
        self.action = action
        self.delay = delay
        self.failures = 0

    async def wait(self, error: Exception):
        """Wait, or raise the error if there is no sense in another attempt"""
        if not is_temporary(error) or is_stopping():
            raise error

        delay = self.delay * min(2**self.failures, self.MAX_GROWTH) * random.uniform(0.2, 1)
        self.failures += 1
        if isinstance(error, redis.exceptions.BusyLoadingError):
            problem = "Redis server is still loading"
        elif isinstance(error, ConnectionRefusedError):
            problem = f"Redis connection refused while {self.action}"
        else:
            problem = f"Redis connection lost while {self.action}"
        logger.warning(f"{problem}, retrying in {delay:.1f} seconds... ({error!r})")
        end = time.monotonic() + delay
        while time.monotonic() < end and not is_stopping():
            await asyncio.sleep(min(0.5, delay))

    def succeeded(self):
        self.failures = 0


async def retry_on_redis_connection_failure(
    fn, *, args=tuple(), retry_delay: float, action: str, timeout: float = None
):
    """Repeatedly call fn in case of Redis connection problems

    With a timeout, a connection which has died without notice counts as a problem too.
    """
    reconnect = Reconnect(action, retry_delay)
    while True:
        try:
            return await wait_for_answer(fn(*args), timeout)
        except Exception as e:  # pylint: disable=broad-except
            await reconnect.wait(e)
