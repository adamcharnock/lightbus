import logging
import time
from typing import Mapping, TYPE_CHECKING

from lightbus.transports.base import ResultTransport, ResultMessage, RpcMessage
from lightbus.log import L, Bold
from lightbus.serializers import BlobMessageSerializer, BlobMessageDeserializer
from lightbus.transports.redis.connection import (
    LOWEST_BYTES_PER_SECOND,
    MAX_BLOCK_TIME,
    RESPONSE_TIMEOUT,
)
from lightbus.transports.redis.utilities import (
    RedisTransportMixin,
    is_temporary,
    retry_on_redis_connection_failure,
)
from lightbus.utilities.frozendict import frozendict
from lightbus.utilities.human import human_time
from lightbus.utilities.importing import import_from_string

if TYPE_CHECKING:
    # pylint: disable=unused-import,cyclic-import
    from lightbus.config import Config
    from lightbus.client import BusClient

logger = logging.getLogger("lightbus.transports.redis")


class RedisResultTransport(RedisTransportMixin, ResultTransport):
    """Redis result transport

    For a description of the protocol see https://lightbus.org/reference/protocols/rpc-and-result/
    """

    def __init__(
        self,
        *,
        redis_pool=None,
        url=None,
        serializer=BlobMessageSerializer(),
        deserializer=BlobMessageDeserializer(ResultMessage),
        connection_parameters: Mapping = frozendict(maxsize=100),
        result_ttl=60,
        rpc_timeout=5,
    ):
        # NOTE: We use the blob message_serializer here, as the results come back as single values in a redis list
        self.set_redis_pool(redis_pool, url, connection_parameters)
        self.serializer = serializer
        self.deserializer = deserializer
        self.result_ttl = result_ttl
        self.rpc_timeout = rpc_timeout
        super().__init__()

    @classmethod
    def from_config(
        cls,
        config: "Config",
        url: str = "redis://127.0.0.1:6379/0",
        serializer: str = "lightbus.serializers.BlobMessageSerializer",
        deserializer: str = "lightbus.serializers.BlobMessageDeserializer",
        connection_parameters: Mapping = frozendict(maxsize=100),
        result_ttl=60,
        rpc_timeout=5,
    ):
        serializer = import_from_string(serializer)()
        deserializer = import_from_string(deserializer)(ResultMessage)

        return cls(
            url=url,
            serializer=serializer,
            deserializer=deserializer,
            connection_parameters=connection_parameters,
            result_ttl=result_ttl,
            rpc_timeout=rpc_timeout,
        )

    async def get_return_path(self, rpc_message: RpcMessage) -> str:
        """Get the return path for the given message

        The return path is sent with the outgoing RPC message and
        tells the received where the caller expects to find the result.

        In this case, the return patch specifies a specific key in redis
        in which the results should be placed.
        """
        return "redis+key://{}.{}:result:{}".format(
            rpc_message.api_name, rpc_message.procedure_name, rpc_message.id
        )

    def _parse_return_path(self, return_path: str) -> str:
        """Get the redis key specified by the given return path"""
        if not return_path.startswith("redis+key://"):
            raise AssertionError(f"Invalid return path specified: {return_path}")
        return return_path[12:]

    async def send_result(
        self, rpc_message: RpcMessage, result_message: ResultMessage, return_path: str
    ):
        """Send the result back to the caller"""
        logger.debug(
            L(
                "Sending result {} into Redis using return path {}",
                Bold(result_message),
                Bold(return_path),
            )
        )
        redis_key = self._parse_return_path(return_path)

        start_time = time.time()
        serialized = self.serializer(result_message)
        # Sending it twice does no harm, as the caller only takes one
        try:
            await retry_on_redis_connection_failure(
                fn=self._send_result,
                args=[redis_key, serialized],
                retry_delay=1,
                action="sending a result",
                # A large result can take long to send
                timeout=RESPONSE_TIMEOUT + len(serialized) / LOWEST_BYTES_PER_SECOND,
            )
        except Exception as e:  # pylint: disable=broad-except
            if not is_temporary(e):
                raise
            # There is no other attempt, because the worker has been told to stop. This is no error of
            # the call, so do not tell the caller that it was one.
            logger.error(
                f"Could not send the result of {rpc_message.canonical_name} before the worker"
                f" stopped, because the Redis connection was lost ({e!r})"
            )
            return

        logger.debug(
            L(
                "➡ Sent result {} into Redis in {} using return path {}",
                Bold(result_message),
                human_time(time.time() - start_time),
                Bold(return_path),
            )
        )

    async def _send_result(self, redis_key: str, serialized: str):
        redis = await self.connection_manager()
        p = redis.pipeline(transaction=False)
        p.lpush(redis_key, serialized)
        p.pexpire(redis_key, int(self.result_ttl * 1000))
        await p.execute()

    async def receive_result(
        self, rpc_message: RpcMessage, return_path: str, options: dict
    ) -> ResultMessage:
        """Await a result from the processing worker"""
        logger.debug(L("Awaiting Redis result for RPC message: {}", Bold(rpc_message)))
        redis_key = self._parse_return_path(return_path)

        redis = await self.connection_for_worker()
        start_time = time.time()
        result = None
        while not result:
            # We ask again and again, to notice if the connection has died. The client
            # limits the time for the whole call.
            result = await redis.blpop(redis_key, timeout=MAX_BLOCK_TIME)
        _, serialized = result

        result_message = self.deserializer(
            serialized, api_name=rpc_message.api_name, procedure_name=rpc_message.procedure_name
        )

        logger.debug(
            L(
                "⬅ Received Redis result in {} for RPC message {}: {}",
                human_time(time.time() - start_time),
                rpc_message,
                Bold(result_message.result),
            )
        )

        return result_message
