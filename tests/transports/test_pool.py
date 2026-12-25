import asyncio
import gc
import os
from asyncio import Future
from concurrent.futures.thread import ThreadPoolExecutor
from functools import partial
import threading
from threading import Thread
from unittest.mock import MagicMock

import pytest

from lightbus import DebugEventTransport, RedisEventTransport, EventTransport, EventMessage
from lightbus.config import Config
from lightbus.exceptions import (
    CannotShrinkEmptyPool,
    CannotProxyPrivateMethod,
    CannotProxySynchronousMethod,
    CannotProxyProperty,
)
from lightbus.transports.pool import MAX_IDLE, TransportPool
from lightbus.utilities.async_tools import block

pytestmark = pytest.mark.unit


@pytest.fixture()
async def dummy_pool():
    pool = TransportPool(
        transport_class=DebugEventTransport,
        transport_config=DebugEventTransport.Config(),
        config=Config.default(),
    )
    yield pool
    await pool.close()


@pytest.fixture()
async def redis_pool(redis_server_url):
    pool = TransportPool(
        transport_class=RedisEventTransport,
        transport_config=RedisEventTransport.Config(url=redis_server_url),
        config=Config.default(),
    )
    yield pool
    await pool.close()


@pytest.fixture()
async def attr_test_pool(redis_server_url):
    """Used for testing attribute access only"""

    class AttrTestEventTransport(EventTransport):
        class_prop = True

        async def async_method(self):
            return True

        def sync_method(self):
            return True

        async def _async_private_method(self):
            return True

    pool = TransportPool(
        transport_class=AttrTestEventTransport,
        transport_config=AttrTestEventTransport.Config(),
        config=Config.default(),
    )
    yield pool
    await pool.close()


def test_equal(dummy_pool):
    """Test the __eq__ method"""
    assert dummy_pool == TransportPool(
        transport_class=DebugEventTransport,
        transport_config=DebugEventTransport.Config(),
        config=Config.default(),
    )


def test_not_equal(redis_pool, redis_server_url):
    """Test the __eq__ method"""
    assert redis_pool != TransportPool(
        transport_class=RedisEventTransport,
        transport_config=RedisEventTransport.Config(url=redis_server_url, service_name="123"),
        config=Config.default(),
    )


def test_hash_equal(dummy_pool):
    """Test the __hash__ method"""
    assert hash(dummy_pool) == hash(
        TransportPool(
            transport_class=DebugEventTransport,
            transport_config=DebugEventTransport.Config(),
            config=Config.default(),
        )
    )


def test_group_by_pool_with_connection_parameters():
    """The parameters are a dict, which has no hash"""

    def pool(maxsize):
        return TransportPool(
            transport_class=RedisEventTransport,
            transport_config=RedisEventTransport.Config(connection_parameters={"maxsize": maxsize}),
            config=Config.default(),
        )

    assert len({pool(5), pool(5), pool(6)}) == 2


@pytest.mark.asyncio
async def test_grow(dummy_pool: TransportPool):
    assert dummy_pool.free == 0
    assert dummy_pool.in_use == 0

    await dummy_pool.grow()
    assert dummy_pool.free == 1
    assert dummy_pool.in_use == 0

    await dummy_pool.grow()
    assert dummy_pool.free == 2
    assert dummy_pool.in_use == 0


@pytest.mark.asyncio
async def test_shrink(dummy_pool: TransportPool):
    await dummy_pool.grow()
    await dummy_pool.grow()

    await dummy_pool.shrink()
    await dummy_pool.shrink()
    assert dummy_pool.free == 0


@pytest.mark.asyncio
async def test_shrink_when_empty(dummy_pool: TransportPool):
    with pytest.raises(CannotShrinkEmptyPool):
        await dummy_pool.shrink()


@pytest.mark.asyncio
async def test_checkout_checkin(dummy_pool: TransportPool):
    transport = await dummy_pool.checkout()
    assert isinstance(transport, DebugEventTransport)
    assert dummy_pool.free == 0
    assert dummy_pool.in_use == 1

    await dummy_pool.checkin(transport)
    assert dummy_pool.free == 1
    assert dummy_pool.in_use == 0


@pytest.mark.asyncio
async def test_checking_to_closed_transport(mocker, redis_pool: TransportPool):
    transport = await redis_pool.checkout()
    mocker.spy(transport, "close")

    # Close the pool
    await redis_pool.close()

    # Should work even though pool is closed
    await transport.send_event(EventMessage(api_name="api", event_name="event"), options={})

    # Check the transport into the closed pool
    await redis_pool.checkin(transport)

    # The transport has been closed by the pool
    assert transport.close.called


def test_threads_keep_their_transports(mocker, redis_pool: TransportPool):
    """Each thread has transports of its own, and uses them again"""
    mocker.spy(redis_pool, "_create_transport")

    def fire_many(_):
        loop = asyncio.new_event_loop()
        for _ in range(25):
            message = EventMessage(api_name="api", event_name="event")
            loop.run_until_complete(redis_pool.send_event(message, options={}))
        loop.run_until_complete(redis_pool.shrink())
        loop.close()

    with ThreadPoolExecutor(max_workers=20) as executor:
        list(executor.map(fire_many, range(20)))

    assert redis_pool._create_transport.call_count == 20


def test_each_event_loop_has_its_own_transports(redis_pool: TransportPool):
    """Such as with asyncio.run(), which creates an event loop each time"""

    async def fire():
        await redis_pool.send_event(EventMessage(api_name="api", event_name="event"), options={})

    for _ in range(3):
        asyncio.run(fire())
        # They are closed together with the loop
        assert redis_pool.total == 0


@pytest.mark.asyncio
async def test_overlapping_contexts(dummy_pool: TransportPool):
    """Each task checks in the transport which it checked out"""
    first_done = asyncio.Event()
    in_second = asyncio.Event()

    async def first():
        async with dummy_pool:
            await in_second.wait()
        first_done.set()

    async def second():
        async with dummy_pool as transport:
            in_second.set()
            await first_done.wait()
            assert (await dummy_pool._this_loop()).in_use == {transport}

    await asyncio.gather(first(), second())
    assert dummy_pool.free == 2
    assert dummy_pool.in_use == 0


@pytest.mark.asyncio
async def test_does_not_keep_many_idle_transports(dummy_pool: TransportPool):
    transports = [await dummy_pool.checkout() for _ in range(MAX_IDLE + 5)]
    assert dummy_pool.in_use == MAX_IDLE + 5
    for transport in transports:
        await dummy_pool.checkin(transport)
    assert dummy_pool.in_use == 0
    assert dummy_pool.free == MAX_IDLE


@pytest.mark.asyncio
async def test_closes_transports_which_nobody_uses(mocker, dummy_pool: TransportPool):
    transports = [await dummy_pool.checkout() for _ in range(5)]
    for transport in transports:
        await dummy_pool.checkin(transport)
    assert dummy_pool.free == 5

    mocker.patch("lightbus.transports.pool.MAX_IDLE_SECONDS", 0.2)
    for _ in range(3):
        await asyncio.sleep(0.1)
        async with dummy_pool as transport:
            # The one used last
            assert transport is transports[-1]
    assert dummy_pool.free == 1


def wait_for_closing_threads():
    """Connections and loops of ended threads are closed in a thread of their own"""
    for thread in threading.enumerate():
        if thread.name == "lightbus_close_transports":
            thread.join(timeout=5)


def test_forgets_ended_threads(redis_pool: TransportPool):
    def fire():
        message = EventMessage(api_name="api", event_name="event")
        block(redis_pool.send_event(message, options={}), timeout=5)

    for _ in range(3):
        thread = Thread(target=fire)
        thread.start()
        thread.join()
    fire()
    assert redis_pool.total == 1
    wait_for_closing_threads()


@pytest.mark.asyncio
async def test_closes_connections_of_ended_threads(
    redis_pool: TransportPool, get_total_redis_connections
):
    def fire():
        message = EventMessage(api_name="api", event_name="event")
        block(redis_pool.send_event(message, options={}), timeout=5)

    for _ in range(10):
        thread = Thread(target=fire)
        thread.start()
        thread.join()

    await redis_pool.close()
    await asyncio.to_thread(wait_for_closing_threads)
    assert await get_total_redis_connections() == 1


@pytest.mark.asyncio
async def test_closes_loops_of_ended_threads(
    redis_pool: TransportPool, get_total_redis_connections
):
    """Also if several pools were used in the same thread, as a bus does"""
    pools = [redis_pool] + [
        TransportPool(redis_pool.transport_class, redis_pool.transport_config, redis_pool.config)
        for _ in range(3)
    ]
    loops = []

    def fire():
        for pool in pools:
            message = EventMessage(api_name="api", event_name="event")
            block(pool.send_event(message, options={}), timeout=5)
        loops.append(asyncio.get_event_loop())

    for _ in range(10):
        thread = Thread(target=fire)
        thread.start()
        thread.join()

    await redis_pool.close()
    await asyncio.to_thread(wait_for_closing_threads)
    assert [loop for loop in loops if not loop.is_closed()] == []
    assert await get_total_redis_connections() == 1


@pytest.mark.skipif(not hasattr(os, "fork"), reason="Needs fork()")
@pytest.mark.parametrize("child_uses_pool", [True, False])
def test_fork(redis_pool: TransportPool, child_uses_pool):
    """The child process gets its own connections, and those of the parent keep working"""

    def fire():
        message = EventMessage(api_name="api", event_name="event")
        block(redis_pool.send_event(message, options={}), timeout=5)

    asyncio.set_event_loop(asyncio.new_event_loop())
    fire()

    child = os.fork()
    if not child:
        code = 1
        try:
            assert redis_pool.total == 0
            if child_uses_pool:
                fire()
            gc.collect()
            code = 0
        finally:
            os._exit(code)

    assert os.waitstatus_to_exitcode(os.waitpid(child, 0)[1]) == 0
    fire()
    fire()


@pytest.mark.asyncio
async def test_checkout_checkin_asyncio(
    mocker, redis_pool: TransportPool, get_total_redis_connections
):
    """Check in/out many connections concurrently (using asyncio tasks)

    Unlike using threads, this should grow the pool
    """
    mocker.spy(redis_pool, "_create_transport")
    mocker.spy(redis_pool, "_close_transport")

    async def _check_in_out():
        transport = await redis_pool.checkout()
        # Ensure we do something here in order to slow down the execution
        # time, thereby ensuring our pool starts to fill up. We also need to
        # use the connection to ensure the connection is lazy loaded
        await transport.send_event(EventMessage(api_name="api", event_name="event"), options={})
        await asyncio.sleep(0.02)
        await redis_pool.checkin(transport)

    async def _check_in_out_loop():
        for _ in range(0, 500 // 20):
            await _check_in_out()

    tasks = [asyncio.create_task(_check_in_out_loop()) for _ in range(0, 20)]
    await asyncio.wait(tasks)
    await redis_pool.close()

    # Stop the test being flakey
    await asyncio.sleep(0.2)

    assert redis_pool._create_transport.call_count >= 20
    assert redis_pool._close_transport.call_count == redis_pool._create_transport.call_count
    assert await get_total_redis_connections() == 1


@pytest.mark.asyncio
async def test_context(dummy_pool: TransportPool):
    async with dummy_pool as transport:
        assert isinstance(transport, DebugEventTransport)

    assert dummy_pool.free == 1
    assert dummy_pool.in_use == 0


@pytest.mark.asyncio
async def test_close(dummy_pool: TransportPool):
    await dummy_pool.grow()
    transport = (await dummy_pool._this_loop()).idle[0][0]

    # Fancy footwork to mock the close coroutine
    # (because it is async, not sync)
    f = Future()
    f.set_result(None)
    transport.close = MagicMock(return_value=f)

    await dummy_pool.close()
    assert transport.close.called

    assert dummy_pool.free == 0
    assert dummy_pool.in_use == 0


@pytest.mark.asyncio
async def test_proxy_attr_async(attr_test_pool: TransportPool):
    # Passes method call through to underlying transport
    result = await attr_test_pool.async_method()
    assert result

    # Transport was created, used, and is now freed up
    assert attr_test_pool.free == 1
    assert attr_test_pool.in_use == 0


@pytest.mark.asyncio
async def test_proxy_sync(attr_test_pool: TransportPool):
    # Will raise errors as pass-through is only available for async public methods
    with pytest.raises(CannotProxySynchronousMethod):
        await attr_test_pool.sync_method()

    assert attr_test_pool.free == 0
    assert attr_test_pool.in_use == 0


@pytest.mark.asyncio
async def test_proxy_async_private(attr_test_pool: TransportPool):
    # Will raise errors as pass-through is only available for async public methods
    with pytest.raises(CannotProxyPrivateMethod):
        await attr_test_pool._async_private_method()

    assert attr_test_pool.free == 0
    assert attr_test_pool.in_use == 0


@pytest.mark.asyncio
async def test_proxy_property(attr_test_pool: TransportPool):
    # Will raise errors as pass-through is only available for async public methods
    with pytest.raises(CannotProxyProperty):
        _ = attr_test_pool.class_prop

    assert attr_test_pool.free == 0
    assert attr_test_pool.in_use == 0


@pytest.mark.asyncio
async def test_attr_proxy_not_found(attr_test_pool: TransportPool):
    with pytest.raises(AttributeError):
        _ = attr_test_pool.foo

    assert attr_test_pool.free == 0
    assert attr_test_pool.in_use == 0


@pytest.mark.asyncio
async def test_close_with_transports_from_child_thread(redis_pool: TransportPool):
    """Test that the pool can be closed when it contains transports created within a child thread"""
    flag = False

    async def thread():
        nonlocal flag
        async with redis_pool as transport:
            # Do something to ensure a connection gets made
            async for _ in transport.history("foo", "bar"):
                pass
            flag = True

    fn = partial(asyncio.run, thread())
    t = Thread(target=fn)
    t.start()
    t.join()

    # Ensure we actually went and connected to redis
    assert flag

    await redis_pool.close()
    assert redis_pool.in_use == 0
    assert redis_pool.free == 0
