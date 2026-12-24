import asyncio
import logging
from datetime import datetime, timezone
from typing import Optional, Mapping

import redis
from redis.asyncio import ConnectionPool, Redis

from lightbus.transports.base import EventMessage
from lightbus.exceptions import LightbusException, TransportIsClosed
from lightbus.transports.redis.connection import create_redis_client, use_redis_pool
from lightbus.utilities.frozendict import frozendict
from lightbus.utilities.human import without_password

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

    def set_redis_pool(
        self,
        redis_pool: Optional[Redis],
        url: str = None,
        connection_parameters: Mapping = frozendict(),
    ):
        self._redis_pool = None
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
                address=parameters.get("path")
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
            host, port = parameters.get("host", "localhost"), parameters.get("port", 6379)
            address = parameters.get("path") or f"{host}:{port}"
            return f"redis://{address}/{parameters.get('db') or 0}"
        else:
            return without_password(str(self.connection_parameters.get("address", "Unknown URL")))


async def retry_on_redis_connection_failure(fn, *, args=tuple(), retry_delay: int, action: str):
    """Decorator to repeatedly call fn in case of Redis connection problems"""
    while True:
        try:
            return await fn(*args)
        except redis.exceptions.BusyLoadingError:
            logger.warning(
                f"Redis server is still loading, retrying " f"in {retry_delay} seconds..."
            )
            await asyncio.sleep(retry_delay)
        except redis.AuthenticationError:
            # For redis-py this is a connection error too, but trying again will not help
            raise
        except (redis.ConnectionError, ConnectionResetError):
            logger.warning(
                f"Redis connection lost while {action}, reconnecting "
                f"in {retry_delay} seconds..."
            )
            await asyncio.sleep(retry_delay)
        except ConnectionRefusedError:
            logger.warning(
                f"Redis connection refused while {action}, retrying " f"in {retry_delay} seconds..."
            )
            await asyncio.sleep(retry_delay)
