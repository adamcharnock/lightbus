import asyncio
import logging
import time
from typing import Mapping, Optional, Sequence, TYPE_CHECKING

from redis import BusyLoadingError, RedisError
from redis import ConnectionError as RedisConnectionError, TimeoutError as RedisTimeoutError

from lightbus.transports.base import RpcTransport, RpcMessage, Api
from lightbus.exceptions import TransportIsClosed
from lightbus.log import LBullets, L, Bold
from lightbus.serializers import BlobMessageSerializer, BlobMessageDeserializer
from lightbus.transports.redis.connection import MAX_BLOCK_TIME, RESPONSE_TIMEOUT
from lightbus.transports.redis.utilities import (
    RedisTransportMixin,
    retry_on_redis_connection_failure,
)
from lightbus.utilities.frozendict import frozendict
from lightbus.utilities.human import human_time
from lightbus.utilities.importing import import_from_string
from lightbus.utilities.worker_tasks import finish_before_stop, take_what_arrives

if TYPE_CHECKING:
    # pylint: disable=unused-import,cyclic-import
    from lightbus.config import Config
    from lightbus.client import BusClient

logger = logging.getLogger("lightbus.transports.redis")


class RedisRpcTransport(RedisTransportMixin, RpcTransport):
    """Redis RPC transport providing at-most-once delivery

    This transport uses a redis list and a blocking pop operation
    to distribute an RPC call to a single RPC consumer.

    Each call also has a corresponding expiry key created. Once the
    key expires it should be assumed that the RPC call has timed
    out and that therefore should be discarded rather than
    be processed.
    """

    def __init__(
        self,
        *,
        redis_pool=None,
        url=None,
        serializer=BlobMessageSerializer(),
        deserializer=BlobMessageDeserializer(RpcMessage),
        connection_parameters: Mapping = frozendict(maxsize=100),
        batch_size=10,
        rpc_timeout=5,
        rpc_retry_delay=1,
        consumption_restart_delay=5,
    ):
        self.set_redis_pool(redis_pool, url, connection_parameters)
        self._latest_ids = {}
        self.serializer = serializer
        self.deserializer = deserializer
        self.batch_size = batch_size
        self.rpc_timeout = rpc_timeout
        self.rpc_retry_delay = rpc_retry_delay
        self.consumption_restart_delay = consumption_restart_delay
        super().__init__()

    @classmethod
    def from_config(
        cls,
        config: "Config",
        url: str = "redis://127.0.0.1:6379/0",
        connection_parameters: Mapping = frozendict(maxsize=100),
        batch_size: int = 10,
        serializer: str = "lightbus.serializers.BlobMessageSerializer",
        deserializer: str = "lightbus.serializers.BlobMessageDeserializer",
        rpc_timeout: int = 5,
        rpc_retry_delay: int = 1,
        consumption_restart_delay: int = 5,
    ):
        serializer = import_from_string(serializer)()
        deserializer = import_from_string(deserializer)(RpcMessage)

        return cls(
            url=url,
            serializer=serializer,
            deserializer=deserializer,
            connection_parameters=connection_parameters,
            batch_size=batch_size,
            rpc_timeout=rpc_timeout,
            rpc_retry_delay=rpc_retry_delay,
            consumption_restart_delay=consumption_restart_delay,
        )

    async def call_rpc(self, rpc_message: RpcMessage, options: dict):
        """Emit a call to a remote procedure

        This only sends the request, it does not await any result (see RedisResultTransport)
        """
        queue_key = f"{rpc_message.api_name}:rpc_queue"
        expiry_key = f"rpc_expiry_key:{rpc_message.id}"
        logger.debug(
            LBullets(
                L("Enqueuing message {} in Redis list {}", Bold(rpc_message), Bold(queue_key)),
                items=dict(**rpc_message.get_metadata(), kwargs=rpc_message.get_kwargs()),
            )
        )

        start_time = time.time()
        for try_number in range(3, 0, -1):
            last_try = try_number == 1
            try:
                await self._call_rpc(
                    rpc_message, queue_key, expiry_key, timeout=options.get("timeout")
                )
                break
            except (RedisError, ConnectionResetError) as e:
                if not last_try:
                    logger.debug(
                        f"Retrying sending of message. Will retry {try_number} more times. "
                        f"Error was {type(e).__name__}: {e}"
                    )
                    await asyncio.sleep(self.rpc_retry_delay)
                else:
                    raise

        logger.debug(
            L(
                "Enqueued message {} in Redis in {} stream {}",
                Bold(rpc_message),
                human_time(time.time() - start_time),
                Bold(queue_key),
            )
        )

    async def _call_rpc(
        self, rpc_message: RpcMessage, queue_key: str, expiry_key: str, timeout: Optional[float]
    ):
        """Send the call. An error means that no worker can have received it."""
        redis = await self.connection_manager()
        p = redis.pipeline(transaction=False)
        # Workers ignore a call without this key. So it comes first, and lasts for as long as the
        # caller waits.
        expires_after = max(self.rpc_timeout, timeout or 0)
        p.set(expiry_key, 1, px=int(expires_after * 1000))
        p.rpush(queue_key, self.serializer(rpc_message))
        # Connect in a separate step, to know whether something may have been sent when it fails
        p.connection = await redis.connection_pool.get_connection("PIPELINE")
        try:
            await p.execute()
        except BusyLoadingError:
            raise
        except (ConnectionError, RedisConnectionError, RedisTimeoutError) as e:
            # Do not send it again, as it would be executed twice if it has arrived
            logger.warning(
                f"Connection lost while calling {rpc_message.canonical_name}. The call may have"
                f" arrived, so will wait for the result. ({e!r})"
            )

    async def consume_rpcs(self, apis: Sequence[Api]) -> Sequence[RpcMessage]:
        """Consume RPCs for the given APIs"""
        if self._closed:
            # Triggered during shutdown
            raise TransportIsClosed("Transport is closed. Cannot consume RPCs")

        return await retry_on_redis_connection_failure(
            fn=self._consume_rpcs,
            args=[apis],
            retry_delay=self.consumption_restart_delay,
            action="consuming RPCs",
        )

    async def _consume_rpcs(self, apis: Sequence[Api]) -> Sequence[RpcMessage]:
        # Get the name of each list queue
        queue_keys = ["{}:rpc_queue".format(api.meta.name) for api in apis]

        logger.debug(
            LBullets(
                "Consuming RPCs from",
                items=["{} ({})".format(s, self._latest_ids.get(s, "$")) for s in queue_keys],
            )
        )

        redis = await self.connection_for_worker()
        popped = await take_what_arrives(redis.blpop(queue_keys, timeout=MAX_BLOCK_TIME))
        if not popped:
            return []

        stream, data = popped
        stream = stream.decode("utf8")
        rpc_message = self.deserializer(data)
        expiry_key = f"rpc_expiry_key:{rpc_message.id}"
        # Nobody else has the call now, so do not drop it if the connection is lost here
        with finish_before_stop():
            key_deleted = await retry_on_redis_connection_failure(
                fn=redis.delete,
                args=[expiry_key],
                retry_delay=self.consumption_restart_delay,
                action="consuming RPCs",
                timeout=RESPONSE_TIMEOUT,
            )

        if not key_deleted:
            logger.warning(
                f"Ignored a call of {rpc_message.canonical_name}, because its caller has given up"
                " waiting"
            )
            return []

        logger.debug(
            LBullets(
                L("⬅ Received RPC message on stream {}", Bold(stream)),
                items=dict(**rpc_message.get_metadata(), kwargs=rpc_message.get_kwargs()),
            )
        )

        return [rpc_message]
