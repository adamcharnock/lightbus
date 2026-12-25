import asyncio
import logging
import random
import time
from collections import OrderedDict
from datetime import datetime
from enum import Enum
from itertools import chain
from typing import (
    Mapping,
    Optional,
    List,
    Tuple,
    Union,
    Sequence,
    Set,
    AsyncGenerator,
    Iterable,
    TYPE_CHECKING,
)

from redis import BusyLoadingError, ResponseError

from lightbus.client.utilities import ErrorQueueType
from lightbus.transports.base import EventTransport, EventMessage
from lightbus.log import LBullets, L, Bold
from lightbus.serializers import ByFieldMessageSerializer, ByFieldMessageDeserializer
from lightbus.transports.redis.connection import (
    MAX_BLOCK_TIME,
    RESPONSE_TIMEOUT,
    wait_for_answer,
)
from lightbus.transports.redis.utilities import (
    MAX_SEQUENCE,
    Reconnect,
    RedisEventMessage,
    RedisTransportMixin,
    normalise_since_value,
    datetime_to_redis_steam_id,
    is_temporary,
    redis_stream_id_add_one,
    redis_stream_id_subtract_one,
    retry_on_redis_connection_failure,
)
from lightbus.utilities.frozendict import frozendict
from lightbus.utilities.human import human_time
from lightbus.utilities.importing import import_from_string
from lightbus.utilities.worker_tasks import is_stopping

if TYPE_CHECKING:
    # pylint: disable=unused-import,cyclic-import
    from lightbus.config import Config
    from lightbus.client import BusClient


logger = logging.getLogger("lightbus.transports.redis")

Since = Union[str, datetime, None]

# Reading our pending events from here on returns nothing, and leaves those events as they are. The
# highest ID of all would mean the same as ">".
AFTER_ALL_EVENTS = f"{MAX_SEQUENCE}-{MAX_SEQUENCE - 1}"

# In seconds. Redis does not tell its replicas when a consumer last asked for events. So after a
# failover, a living consumer can look abandoned until it has reconnected and asked again. Hence we
# only clean up once our connection has lasted for this long.
CLEANUP_DELAY = 300


class StreamUse(Enum):
    PER_API = "per_api"
    PER_EVENT = "per_event"

    def __eq__(self, other):
        # pylint: disable=comparison-with-callable
        if isinstance(other, str):
            return self.value == other
        else:
            return super().__eq__(other)

    # Need to define this manually because we also
    # defined __eq__
    __hash__ = Enum.__hash__


class RedisEventTransport(RedisTransportMixin, EventTransport):
    """Redis Event Transport

    For a description of the protocol see https://lightbus.org/reference/protocols/event/
    """

    def __init__(
        self,
        redis_pool=None,
        *,
        service_name: str,
        consumer_name: str,
        url=None,
        serializer=ByFieldMessageSerializer(),
        deserializer=ByFieldMessageDeserializer(RedisEventMessage),
        connection_parameters: Mapping = frozendict(maxsize=100),
        batch_size=10,
        reclaim_batch_size: int = None,
        acknowledgement_timeout: float = 60,
        reclaim_interval: float = 60,
        max_stream_length: Optional[int] = 100_000,
        stream_use: StreamUse = StreamUse.PER_API,
        consumption_restart_delay: int = 5,
        consumer_ttl: int = 2_592_000,
        send_retry_timeout: float = 0,
    ):
        self.set_redis_pool(redis_pool, url, connection_parameters)
        self.batch_size = batch_size
        self.reclaim_batch_size = reclaim_batch_size if reclaim_batch_size else batch_size * 10
        self.service_name = service_name
        self.consumer_name = consumer_name
        self.acknowledgement_timeout = acknowledgement_timeout
        self.reclaim_interval = reclaim_interval
        self.max_stream_length = max_stream_length
        self.stream_use = stream_use
        self.consumption_restart_delay = consumption_restart_delay
        self.consumer_ttl = consumer_ttl
        self.send_retry_timeout = send_retry_timeout
        super().__init__(serializer=serializer, deserializer=deserializer)

    @classmethod
    def from_config(
        cls,
        config: "Config",
        service_name: str = None,
        consumer_name: str = None,
        url: str = "redis://127.0.0.1:6379/0",
        connection_parameters: Mapping = frozendict(maxsize=100),
        batch_size: int = 10,
        reclaim_batch_size: int = None,
        serializer: str = "lightbus.serializers.ByFieldMessageSerializer",
        deserializer: str = "lightbus.serializers.ByFieldMessageDeserializer",
        acknowledgement_timeout: float = 60,
        reclaim_interval: Optional[float] = None,
        max_stream_length: Optional[int] = 100_000,
        stream_use: StreamUse = StreamUse.PER_API,
        consumption_restart_delay: int = 5,
        consumer_ttl: int = 2_592_000,
        send_retry_timeout: float = 0,
    ):
        serializer = import_from_string(serializer)()
        deserializer = import_from_string(deserializer)(RedisEventMessage)
        service_name = service_name or config.service_name
        consumer_name = consumer_name or config.process_name
        if isinstance(stream_use, str):
            stream_use = StreamUse[stream_use.upper()]

        if reclaim_interval is None:
            reclaim_interval = acknowledgement_timeout

        return cls(
            redis_pool=None,
            service_name=service_name,
            consumer_name=consumer_name,
            url=url,
            connection_parameters=connection_parameters,
            batch_size=batch_size,
            reclaim_batch_size=reclaim_batch_size,
            serializer=serializer,
            deserializer=deserializer,
            acknowledgement_timeout=acknowledgement_timeout,
            reclaim_interval=reclaim_interval,
            max_stream_length=max_stream_length or None,
            stream_use=stream_use,
            consumption_restart_delay=consumption_restart_delay,
            consumer_ttl=consumer_ttl,
            send_retry_timeout=send_retry_timeout,
        )

    async def send_event(self, event_message: EventMessage, options: dict):
        """Publish an event"""
        stream = self._get_stream_names(
            listen_for=[(event_message.api_name, event_message.event_name)]
        )[0]

        logger.debug(
            LBullets(
                L(
                    "Enqueuing event message {} in Redis stream {}",
                    Bold(event_message),
                    Bold(stream),
                ),
                items=dict(**event_message.get_metadata(), kwargs=event_message.get_kwargs()),
            )
        )

        start_time = time.time()
        native_id = await self._add_to_stream(stream, self.serializer(event_message))

        logger.debug(
            L(
                "Enqueued event message {} in Redis in {} stream {}",
                Bold(event_message.canonical_name),
                human_time(time.time() - start_time),
                Bold(stream),
            )
        )

        event_message.native_id = native_id.decode("utf8")
        return event_message

    async def _add_to_stream(self, stream: str, fields: dict) -> bytes:
        """Send an event, and get the ID which Redis gave it"""
        max_length = self.max_stream_length or None
        if not self.send_retry_timeout:
            redis = await self.connection_manager()
            return await redis.xadd(stream, fields, maxlen=max_length, approximate=True)

        limit = ["MAXLEN", "~", max_length] if max_length else []
        command = ["XADD", stream, *limit, "*", *chain.from_iterable(fields.items())]
        give_up_at = time.monotonic() + self.send_retry_timeout
        is_first_failure = True
        while True:
            pool = (await self.connection_manager()).connection_pool
            connection = None
            try:
                connection = await pool.get_connection("XADD")
                # Not with the client. If the user has provided it, it may try again by itself, and
                # then we cannot know whether the event has arrived.
                await connection.send_command(*command)
                return await connection.read_response()
            except Exception as e:  # pylint: disable=broad-except
                # Listeners could get the event twice if we send it again after it has arrived
                has_not_arrived = connection is None or isinstance(
                    e, (BusyLoadingError, ResponseError)
                )
                if (
                    not has_not_arrived
                    or not is_temporary(e)
                    or is_stopping()
                    or time.monotonic() >= give_up_at
                ):
                    raise
                if is_first_failure:
                    logger.warning(
                        f"An event for the stream {stream} could not be sent. Will try again for up"
                        f" to {self.send_retry_timeout:g} seconds. ({e!r})"
                    )
                    is_first_failure = False
                if connection:
                    # Only a new one can lead to another server
                    await connection.disconnect()
            finally:
                if connection:
                    await pool.release(connection)
            await asyncio.sleep(random.uniform(0.2, 0.6))

    async def consume(
        self,
        listen_for: List[Tuple[str, str]],
        listener_name: str,
        error_queue: ErrorQueueType,
        since: Union[Since, Sequence[Since]] = "$",
        forever=True,
    ) -> AsyncGenerator[List[RedisEventMessage], None]:
        """Consume events for the given APIs"""
        self._sanity_check_listen_for(listen_for)
        if self.stream_use == StreamUse.PER_EVENT and any(name == "*" for _, name in listen_for):
            logger.warning(
                f"Listener '{listener_name}' listens for all events ('*') of an API whose"
                " stream_use option is 'per_event'. It will receive nothing. Either list the"
                " events by name, or set stream_use to 'per_api'."
            )

        consumer_group = f"{self.service_name}-{listener_name}"

        if not isinstance(since, (list, tuple)):
            # Since has been specified as a single value. Normalise it into
            # the value-per-listener format.
            since = [since] * len(listen_for)
        since = map(normalise_since_value, since)

        stream_names = self._get_stream_names(listen_for)
        # Keys are stream names, values as the latest ID consumed from that stream
        streams = OrderedDict(zip(stream_names, since))
        expected_events = {tuple(event) for event in listen_for}

        logger.debug(
            LBullets(
                L(
                    "Consuming events as consumer {} in group {} on streams",
                    Bold(self.consumer_name),
                    Bold(consumer_group),
                ),
                items={"{} ({})".format(*v) for v in streams.items()},
            )
        )

        reconnect = Reconnect("consuming events", self.consumption_restart_delay)
        while True:
            try:
                async for messages in self._consume(
                    streams, consumer_group, expected_events, forever, reconnect
                ):
                    yield messages
                return
            except Exception as e:  # pylint: disable=broad-except
                await reconnect.wait(e)

    async def _consume(
        self,
        streams: Mapping[str, str],
        consumer_group: str,
        expected_events: Set[Tuple[str, str]],
        forever: bool,
        reconnect: Reconnect,
    ) -> AsyncGenerator[List[RedisEventMessage], None]:
        """Yield batches of events, for as long as the connection to Redis lasts

        Everything happens one after the other. So this never takes back an event which its own
        listener is still handling.
        """
        redis = await self.connection_for_worker()
        await self._create_consumer_groups(streams, redis, consumer_group)

        # Start with the events which were delivered to us, but which we did not acknowledge. Either
        # the process died, or the connection was lost before the events arrived here.
        messages = await self._parse_messages(
            await redis.xreadgroup(
                consumer_group, self.consumer_name, {stream: "0" for stream in streams}
            ),
            consumer_group,
            expected_events,
            origin="pending",
        )
        if messages:
            yield messages

        next_reclaim = time.monotonic()
        cleanup_at = time.monotonic() + min(CLEANUP_DELAY, self.consumer_ttl or 0)
        while True:
            if time.monotonic() >= cleanup_at:
                await self._show_sign_of_life(redis, streams, consumer_group)
                await self._cleanup(list(streams))
                cleanup_at = float("inf")

            if time.monotonic() >= next_reclaim:
                await self._show_sign_of_life(redis, streams, consumer_group)
                logger.debug("Checking for any events which need reclaiming")
                async for messages in self._reclaim_lost_messages(
                    list(streams), consumer_group, expected_events
                ):
                    yield messages
                next_reclaim = time.monotonic() + self.reclaim_interval

            seconds_to_wait = min(
                MAX_BLOCK_TIME, next_reclaim - time.monotonic(), cleanup_at - time.monotonic()
            )
            received = await redis.xreadgroup(
                consumer_group,
                self.consumer_name,
                # Using ID '>' indicates we only want new messages which have not
                # been passed to other consumers in this group
                {stream: ">" for stream in streams},
                count=self.batch_size if self.batch_size > 0 else None,
                # Redis would wait for ever if this was 0
                block=max(1, int(seconds_to_wait * 1000)),
            )
            reconnect.succeeded()
            messages = await self._parse_messages(
                received, consumer_group, expected_events, origin="new"
            )
            if messages:
                yield messages

            if received and not forever:
                return

    async def _show_sign_of_life(self, redis, streams: Iterable[str], consumer_group: str):
        """Stop others from deleting us as an abandoned consumer, see _cleanup()

        For most versions of Redis, waiting for new events in vain is no sign of life.
        """
        await redis.xreadgroup(
            consumer_group, self.consumer_name, {stream: AFTER_ALL_EVENTS for stream in streams}
        )

    async def _parse_messages(
        self,
        received: Iterable[Tuple[bytes, bytes, dict]],
        consumer_group: str,
        expected_events: Set[Tuple[str, str]],
        origin: str,
    ) -> List[RedisEventMessage]:
        """Turn what Redis sent us into events, and acknowledge what this listener does not need"""
        redis = await self.connection_for_worker()
        messages = []
        for stream, message_id, fields in received:
            stream, message_id = stream.decode("utf8"), message_id.decode("utf8")
            try:
                message = self._fields_to_message(
                    fields,
                    expected_events,
                    stream=stream,
                    native_id=message_id,
                    consumer_group=consumer_group,
                )
            except (NoopMessage, IgnoreMessage):
                logger.debug(f"Ignoring {origin} event with ID {message_id}")
                await redis.xack(stream, consumer_group, message_id)
                continue

            logger.debug(
                LBullets(
                    L(
                        "⬅ Received {} event {} on stream {}",
                        origin,
                        Bold(message_id),
                        Bold(stream),
                    ),
                    items=dict(**message.get_metadata(), kwargs=message.get_kwargs()),
                )
            )
            messages.append(message)
        return messages

    async def _reclaim_lost_messages(
        self, stream_names: List[str], consumer_group: str, expected_events: Set[Tuple[str, str]]
    ) -> AsyncGenerator[List[EventMessage], None]:
        """Reclaim batches of messages that consumers in the group failed to acknowledge within a timeout.

        The timeout period is specified by the `acknowledgement_timeout` option.
        """
        redis = await self.connection_for_worker()
        # It can be infinite, but Redis needs a number
        timeout = int(min(self.acknowledgement_timeout * 1000, 2**62))
        batch_size = self.reclaim_batch_size if self.reclaim_batch_size > 0 else 100
        for stream in stream_names:
            reclaim_from = "-"
            # Keep pulling reclaimable messages from Redis until there are none left
            while True:
                try:
                    old_messages = await redis.xpending_range(
                        stream, consumer_group, reclaim_from, "+", count=batch_size
                    )
                except ResponseError as e:
                    if "NOGROUP" in str(e):
                        # Group or consumer doesn't exist yet, so stop processing for this loop.
                        break
                    raise
                if not old_messages:
                    break

                claimed = []
                for old_message in old_messages:
                    # XCLAIM honours the timeout too. But without this 'if' we would report that
                    # we try to claim messages which have clearly not timed out yet.
                    if old_message["time_since_delivered"] <= timeout:
                        continue

                    message_id = old_message["message_id"]
                    logger.info(
                        L(
                            "Found timed out event {} in stream {}. Abandoned by {}."
                            " Attempting to reclaim...",
                            Bold(message_id.decode("utf8")),
                            Bold(stream),
                            Bold(old_message["consumer"].decode("utf8")),
                        )
                    )
                    # Do not rely on the ID in the result. It is None if the event was trimmed.
                    claimed += [
                        (stream.encode("utf8"), message_id, fields)
                        for _, fields in await redis.xclaim(
                            stream, consumer_group, self.consumer_name, timeout, [message_id]
                        )
                    ]

                messages = await self._parse_messages(
                    claimed, consumer_group, expected_events, origin="reclaimed"
                )
                if messages:
                    yield messages

                # The start is inclusive, so add one to not get the last message again
                reclaim_from = redis_stream_id_add_one(
                    old_messages[-1]["message_id"].decode("utf8")
                )

    async def acknowledge(self, *event_messages: RedisEventMessage):
        """Acknowledge that a message has been successfully processed"""
        logger.debug(f"Acknowledging successful processing of {len(event_messages)} message(s)")
        await retry_on_redis_connection_failure(
            fn=self._acknowledge,
            args=event_messages,
            retry_delay=self.consumption_restart_delay,
            action="acknowledging events",
            timeout=RESPONSE_TIMEOUT,
        )

    async def _acknowledge(self, *event_messages: RedisEventMessage):
        redis = await self.connection_manager()
        p = redis.pipeline(transaction=False)
        for event_message in event_messages:
            p.xack(event_message.stream, event_message.consumer_group, event_message.native_id)
        await p.execute()

    async def history(
        self,
        api_name,
        event_name,
        start: datetime = None,
        stop: datetime = None,
        start_inclusive: bool = True,
        batch_size: int = 100,
    ) -> AsyncGenerator[EventMessage, None]:
        """Retrieve historical events for the given API

        Will not have any impact on existing consumer groups.
        """
        redis_start = datetime_to_redis_steam_id(start) if start else "-"
        redis_stop = datetime_to_redis_steam_id(stop) if stop else "+"

        if start and not start_inclusive:
            redis_start = redis_stream_id_add_one(redis_start)

        stream_name = self._get_stream_names([(api_name, event_name)])[0]

        logger.debug(
            f"Getting history for stream {stream_name} from {redis_start} ({start}) "
            f"to {redis_stop} ({stop}) in batches of {batch_size}"
        )

        redis = await self.connection_manager()
        messages = True
        while messages:
            messages = await redis.xrevrange(stream_name, redis_stop, redis_start, count=batch_size)
            if not messages:
                return
            for message_id, fields in messages:
                message_id = message_id.decode("utf8")
                redis_stop = redis_stream_id_subtract_one(message_id)
                try:
                    event_message = self._fields_to_message(
                        fields,
                        expected_events={(api_name, event_name)},
                        stream=stream_name,
                        native_id=message_id,
                        consumer_group=None,
                    )
                except (NoopMessage, IgnoreMessage):
                    logger.debug(
                        f"Ignoring NOOP event with ID {message_id} discovered during fetching"
                        " of event history"
                    )
                else:
                    yield event_message

    async def lag(
        self,
        api_name: str,
        event_name: str,
        listener_name: str,
        include_pending: bool = True,
        max_count: Optional[int] = 100,
    ) -> int:
        """How far behind is the given listener for the given api/event?

        This must fetch all lagging messages from Redis, which means
        this cannot be particularly performant for determining the size of large
        lags. The ideal is therefore to set max_count to a sane minimum, thereby
        minimising the number of messages which need to be pulled back.
        Note however, that this method will never return a value larger than
        max_count + the total pending messages.

        If max_count is None then the full lag will be calculated.
        """
        consumer_group = f"{self.service_name}-{listener_name}".encode("utf8")
        stream_name = self._get_stream_names([(api_name, event_name)])[0]

        redis = await self.connection_manager()
        try:
            # Get the groups for the given stream
            groups = await redis.xinfo_groups(stream_name)
        except ResponseError as e:
            if "no such key" in str(e):
                # Steam doesn't exist, so group doesn't exist
                groups = []
            else:
                raise

        for group in groups:
            # Find the group we care about
            if group["name"] == consumer_group:
                if max_count is not None:
                    # We should normally receive the last delivered message in addition to any lagging
                    # messages We take that into account here and is tested by test_lag_max_count_set()
                    max_count += 1

                # This is the part with poor performance. Get all the lagging messages.
                messages = await redis.xrange(
                    stream_name, min=group["last-delivered-id"], count=max_count
                )

                # Messages found, exit our for loop
                break
        else:
            # For loop didn't find any matching consumer groups, return 0
            return 0

        first_message_id = messages[0][0] if messages else None
        total_messages = len(messages)

        if first_message_id == group["last-delivered-id"]:
            # The last delivered message is among the results returned, so
            # take that off our count
            lag = total_messages - 1
        elif max_count is not None and total_messages == max_count:
            # The last delivered message has been deleted, and we received the max_count number of results,
            # which is actually one more than we expected because we incremented max_count above.
            # Therefore fix this by subtracting one
            lag = total_messages - 1
        else:
            # The last delivered message has been deleted,
            # so all returned messages are lagging. We retrieved all messages
            # (rather than limiting with max_count) therefore no need to
            # subtract anything
            lag = total_messages

        if include_pending:
            lag += group["pending"]

        return lag

    async def _create_consumer_groups(self, streams, redis, consumer_group):
        """Ensure the consumer groups exist

        This is means we have to ensure the streams exist too
        """
        for stream, since in streams.items():
            if not await redis.exists(stream):
                # Add a noop to ensure the stream exists
                # TODO: We can now use MKSTREAM, change this logic
                #       Documented here: https://redis.io/topics/streams-intro
                await redis.xadd(stream, {"": ""})

            # Create the group (it may already exist), and join it. If this was not one step, then
            # somebody else's _cleanup() could delete the group while it has no consumers.
            p = redis.pipeline(transaction=True)
            p.xgroup_create(stream, consumer_group, id=since)
            p.xreadgroup(consumer_group, self.consumer_name, {stream: AFTER_ALL_EVENTS})
            results = await wait_for_answer(p.execute(raise_on_error=False), RESPONSE_TIMEOUT)
            for result in results:
                if isinstance(result, Exception) and "BUSYGROUP" not in str(result):
                    raise result

    async def _cleanup(self, stream_names: List[str]):
        """Cleanup old consumers and groups

        A group will be deleted if it contains no consumers.

        A consumer will be deleted if it has been idle for more than consumer_ttl.
        """
        if not self.consumer_ttl:
            # Don't do the cleanup if no TTL is given, consider this to mean
            # cleanup is disabled
            return

        redis = await self.connection_for_worker()
        # For every stream key...
        for stream_name in stream_names:
            consumers: List[Tuple[str, str]] = []

            # Get all the groups for that key...
            try:
                groups = await redis.xinfo_groups(stream_name)
            except ResponseError as e:
                if "no such key" in str(e):
                    # Steam doesn't exist yet
                    groups = []
                else:
                    raise

            for group in groups:
                active_consumers = 0
                group_name = group["name"]

                try:
                    consumers = await redis.xinfo_consumers(stream_name, group_name)
                except ResponseError as e:
                    # Group has already vanished,
                    # perhaps something else is doing a cleanup
                    if "NOGROUP" in str(e):
                        continue

                # Get all the consumers for that group
                for consumer in consumers:
                    consumer_name = consumer["name"]
                    idle_seconds = consumer["idle"] / 1000

                    # And delete the consumer if they have not re-started
                    # listening for self.consumer_ttl seconds
                    if idle_seconds >= self.consumer_ttl:
                        logger.debug(
                            f"Cleaning up consumer {consumer_name} in group {group_name} on"
                            f" stream {stream_name}. The consumer has been idle for"
                            f" {idle_seconds} seconds, which is more than the consumer TTL of"
                            f" {self.consumer_ttl}"
                        )
                        await redis.xgroup_delconsumer(stream_name, group_name, consumer_name)
                    else:
                        active_consumers += 1

                # If no active consumers were found for this group, then delete the entire group
                # on the grounds that it is no longer used and can be cleaned up.
                if not active_consumers:
                    # We do this atomically using a lua script. This avoids race conditions
                    # whereby a new consumer comes into existence the moment before we delete the group
                    try:
                        await redis.eval(ATOMIC_DESTROY_CONSUMER_GROUP, 1, stream_name, group_name)
                    except ResponseError as e:
                        if "NOGROUP" in str(e):
                            # Already deleted
                            pass

    def _fields_to_message(
        self,
        fields: dict,
        expected_events: Set[Tuple[str, str]],
        stream: str,
        native_id: str,
        consumer_group: Optional[str],
    ) -> Optional[RedisEventMessage]:
        """Convert a dict of Redis message fields into a RedisEventMessage"""

        if not fields:
            # Redis returned us a message of 'nil'
            raise NoopMessage()

        if tuple(fields.items()) == ((b"", b""),):
            # Is a noop message, ignore
            raise NoopMessage()

        message = self.deserializer(
            fields, stream=stream, native_id=native_id, consumer_group=consumer_group
        )

        want_message = not expected_events.isdisjoint(
            {(message.api_name, message.event_name), (message.api_name, "*")}
        )
        if self.stream_use == StreamUse.PER_API and not want_message:
            # Only care about events we are listening for. If we have one stream
            # per API then we're probably going to receive some events we don't care about.
            logger.debug(
                f"Ignoring message for unneeded event: {message}. "
                f"Only listening for {', '.join(map('.'.join, expected_events))}"
            )
            raise IgnoreMessage()
        return message

    def _get_stream_names(self, listen_for):
        """Convert a list of api names & event names into stream names

        The format of these names will vary based on the stream_use setting.
        """
        stream_names = []
        for api_name, event_name in listen_for:
            if self.stream_use == StreamUse.PER_EVENT:
                stream_name = f"{api_name}.{event_name}:stream"
            elif self.stream_use == StreamUse.PER_API:
                stream_name = f"{api_name}.*:stream"
            else:
                raise ValueError(
                    "Invalid value for stream_use config option. This should have been caught "
                    "during config validation."
                )
            if stream_name not in stream_names:
                stream_names.append(stream_name)
        return stream_names


class NoopMessage(Exception):
    pass


class IgnoreMessage(Exception):
    pass


# See RedisEventTransport._cleanup()
ATOMIC_DESTROY_CONSUMER_GROUP = """
local stream_name = KEYS[1]
local group_name = ARGV[1]
local consumers = redis.call('xinfo', 'consumers', stream_name, group_name)
if table.getn(consumers) == 0 then
    redis.call('xgroup', 'destroy', stream_name, group_name)
end
"""
