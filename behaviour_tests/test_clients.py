"""Clients: who gets which error, many calls at once, threads, event loops, and closing"""

import pytest

from harness import wait_for

STREAM = "my.shop.*:stream"

pytestmark = pytest.mark.fixed_after_1_3_0a6

SLOW_API = """
class SlowApi(lightbus.Api):
    class Meta:
        name = "my.slow"

    async def sleep(self, seconds: float) -> str:
        await asyncio.sleep(seconds)
        return "done"
"""
SLOW_WORKER = f"{SLOW_API}\nbus = lightbus.create()\nbus.client.register_api(SlowApi())"
CLIENT = f"""
from lightbus.utilities.async_tools import block
{SLOW_API}
bus.client.register_api(OtherApi())
bus.client.register_api(SlowApi())
"""


# Errors


def test_each_fire_gets_its_own_error(service, redis_client):
    result = service.start_client(
        CLIENT + """
@bus.client.after_event_sent()
async def hook(event_message, client):
    if event_message.api_name == "my.other":
        await asyncio.sleep(0.2)

async def fire_later():
    await asyncio.sleep(0.1)
    await bus.my.shop.order_placed.fire_async(order_id=1)

async def main():
    await bus.my.shop.order_placed.fire_async(order_id=0)
    return await asyncio.gather(
        bus.my.other.happened.fire_async(n=1), fire_later(), return_exceptions=True
    )

result = [type(r).__name__ for r in block(main())]
""",
        config=service.config_with_other_api_unreachable(),
    ).result(timeout=20)
    assert result == ["ConnectionRefusedError", "NoneType"]
    assert redis_client.xlen(STREAM) == 2


def test_each_call_gets_its_own_error(service, wait_until_listening):
    config = service.config_with_other_api_unreachable()
    service.start_worker(SLOW_WORKER, config=config)
    wait_until_listening(rpcs=1)
    result = service.start_client(CLIENT + """
async def main():
    return await asyncio.gather(
        bus.my.slow.sleep.call_async(seconds=0.5),
        bus.my.other.ping.call_async(),
        return_exceptions=True,
    )

result = [r if isinstance(r, str) else type(r).__name__ for r in block(main())]
""").result(timeout=20)
    assert result == ["done", "ConnectionRefusedError"]


@pytest.mark.fixed_after_1_3_0a6
def test_error_after_a_cancelled_call(service, wait_until_listening):
    """The caller gives up waiting for some calls. Later ones fail, and say so."""
    config = service.config_with_other_api_unreachable()
    service.start_worker(SLOW_WORKER, config=config)
    wait_until_listening(rpcs=1)
    result = service.start_client(CLIENT + """
async def attempt_async(coroutine, timeout):
    try:
        return await asyncio.wait_for(coroutine, timeout)
    except Exception as e:
        return type(e).__name__

async def main():
    return [
        [await attempt_async(bus.my.slow.sleep.call_async(seconds=1), 0.2) for _ in range(3)],
        [await attempt_async(bus.my.other.ping.call_async(), 3) for _ in range(3)],
    ]

result = block(main())
""").result(timeout=20)
    assert result == [["TimeoutError"] * 3, ["ConnectionRefusedError"] * 3]


def test_error_in_early_hook_is_raised_once(service, redis_client):
    result = service.run_client("""
        @bus.client.before_event_sent(before_plugins=True)
        async def hook(event_message, client):
            if event_message.kwargs["order_id"] == 1:
                raise ValueError("Not this one")

        result = [attempt(bus.my.shop.order_placed.fire, order_id=i) for i in (1, 2, 3)]
        """)
    assert result == ["ValueError", "ok", "ok"]
    assert redis_client.xlen(STREAM) == 2


# Many at once


@pytest.mark.fixed_after_1_3_0a6
def test_connections_after_many_fires(service, redis_client):
    """As many connections as needed are opened. Some are kept, for a minute."""
    client = service.start_client("""
        from lightbus.transports import pool
        from lightbus.utilities.async_tools import block

        async def main():
            await asyncio.gather(
                *[bus.my.shop.order_placed.fire_async(order_id=i) for i in range(1, 300)]
            )

        # This one loads the schema
        bus.my.shop.order_placed.fire(order_id=0)
        block(main())
        record("fired")
        wait_until_released("a minute")
        pool.MAX_IDLE_SECONDS = 0.1
        time.sleep(0.2)
        bus.my.shop.order_placed.fire(order_id=300)
        record("fired later")
        wait_until_released("client")
        """)
    service.wait_for_records("fired")

    def connections():
        # All but those of the test, and of the schema
        return redis_client.info("clients")["connected_clients"] - 2

    wait_for(lambda: connections() <= 100, timeout=3)
    service.release("a minute")
    service.wait_for_records("fired later")
    wait_for(lambda: connections() <= 1, timeout=3)
    service.release("client")
    client.result()
    assert redis_client.xlen(STREAM) == 301


@pytest.mark.fixed_after_1_3_0a6
def test_many_events_over_one_connection(service, redis_client):
    service.run_client("for i in range(1500): bus.my.shop.order_placed.fire(order_id=i)")
    assert redis_client.xlen(STREAM) == 1500


def test_timeout_of_one_call(service, wait_until_listening):
    """The timeout given with a call may be longer than the one in the configuration"""
    config = service.config()
    config["apis"]["default"]["rpc_timeout"] = 1
    service.start_worker(SLOW_WORKER, config=config)
    wait_until_listening(rpcs=1)
    assert service.run_client(CLIENT + """
result = bus.my.slow.sleep.call(seconds=2.5, bus_options={"timeout": 5})
""") == "done"


# Event loops and threads


def test_bus_within_asyncio_run(service, redis_client):
    """The module of the bus is imported before there is an event loop"""
    client = service.start_client("""
        async def main():
            await bus.my.shop.order_placed.fire_async(order_id=1)

        asyncio.run(main())
        asyncio.run(main())
        """)
    client.result(timeout=10)
    assert redis_client.xlen(STREAM) == 2


def test_bus_made_within_asyncio_run(service, redis_client):
    client = service.start_client("""
        async def main():
            bus = lightbus.create()
            bus.client.register_api(ShopApi())
            await bus.my.shop.order_placed.fire_async(order_id=1)
            return bus

        asyncio.run(main()).client.close()
        """)
    client.result(timeout=10)
    assert redis_client.xlen(STREAM) == 1


@pytest.mark.parametrize("threads", [2, 50])
def test_threads_leave_nothing_behind(service, redis_client, threads):
    client = service.start_client("""
        import gc

        def fire(order_id):
            bus.my.shop.order_placed.fire(order_id=order_id)

        for i in range(THREADS):
            thread = threading.Thread(target=fire, args=[i])
            thread.start()
            thread.join()
        gc.collect()
        record("fired")
        wait_until_released("client")
        """.replace("THREADS", str(threads)))
    service.wait_for_records("fired")
    # However many threads there were. The connections of a thread are closed when the next one fires. So one remains of the last
    # thread, and one of the thread which loaded the schema. The third is of this test.
    wait_for(lambda: redis_client.info("clients")["connected_clients"] <= 3)
    service.release("client")
    client.result()
    assert "Task was destroyed" not in client.output
    assert redis_client.xlen(STREAM) == threads


def test_hook_after_a_thread_has_ended(service, redis_client):
    result = service.run_client("""
        @bus.client.before_event_sent()
        async def hook(event_message, client):
            record("hook", service_name=client.config.service_name)

        def fire():
            return attempt(bus.my.shop.order_placed.fire, order_id=1)

        thread = threading.Thread(target=fire)
        thread.start()
        thread.join()
        del thread
        result = [fire(), fire()]
        """)
    assert result == ["ok", "ok"]
    assert len(service.records("hook")) == 3


def test_bus_mocker_sees_other_threads(service, redis_client):
    result = service.run_client("""
        from lightbus.utilities.testing import BusMocker

        with BusMocker(bus, require_mocking=False) as mock:
            thread = threading.Thread(target=lambda: bus.my.shop.order_placed.fire(order_id=1))
            thread.start()
            thread.join()
            result = mock.eventNamesFired
        """)
    assert result == ["my.shop.order_placed"]
    assert not redis_client.exists(STREAM)


def test_threads_share_what_is_registered(service, redis_client):
    result = service.run_client("""
        def register():
            bus.client.register_api(OtherApi())
            bus.my.shop.order_placed.listen(lambda event, order_id: None, listener_name="one")

        thread = threading.Thread(target=register)
        thread.start()
        thread.join()
        def listen():
            bus.my.shop.order_placed.listen(lambda event, order_id: None, listener_name="one")
        result = [bus.client.api_registry.names(), attempt(listen)]
        """)
    assert "my.other" in result[0]
    assert result[1] == "DuplicateListenerName"


# Closing


def test_close_in_one_thread(service, redis_client):
    """Other threads can go on. Closing twice is an error."""
    result = service.run_client("""
        def fire(order_id):
            return attempt(bus.my.shop.order_placed.fire, order_id=order_id)

        def run_thread():
            result.append(fire(1))
            bus.client.close()
            result.append(fire(2))
            result.append(attempt(bus.client.close))

        result = [fire(0)]
        thread = threading.Thread(target=run_thread)
        thread.start()
        thread.join()
        result.append(fire(3))
        """)
    assert result == ["ok", "ok", "TransportPoolIsClosed", "BusAlreadyClosed", "ok"]
    assert redis_client.xlen(STREAM) == 3


def test_use_after_close(service, redis_client):
    """An error at once, in place of waiting"""
    result = service.start_client("""
        from lightbus.utilities.async_tools import block

        def fire_async(order_id):
            block(bus.my.shop.order_placed.fire_async(order_id=order_id), timeout=8)

        bus.my.shop.order_placed.fire(order_id=1)
        bus.client.close()
        started = time.time()
        result = [
            attempt(bus.my.shop.order_placed.fire, order_id=2),
            attempt(fire_async, order_id=3),
            time.time() - started < 1,
        ]
        """).result(timeout=25)
    assert "ok" not in result
    assert result[2]
    assert redis_client.xlen(STREAM) == 1


@pytest.mark.fixed_after_1_3_0a6
def test_close_while_firing(service, redis_client):
    """An event for which fire_async() reports success is stored"""
    result = service.start_client("""
        from lightbus.utilities.async_tools import block

        async def fire_and_close(round):
            bus = lightbus.create()
            bus.client.register_api(ShopApi())
            await bus.my.shop.order_placed.fire_async(order_id=-1)
            fires = {
                i: asyncio.ensure_future(bus.my.shop.order_placed.fire_async(order_id=i))
                for i in range(round * 50, round * 50 + 50)
            }
            for _ in range(round * 3):
                await asyncio.sleep(0)
            await bus.client.close_async()
            done, waiting = await asyncio.wait(fires.values(), timeout=3)
            successful = [i for i, f in fires.items() if f in done and not f.exception()]
            return [successful, len(waiting)]

        # Each round closes at a later moment
        result = [block(fire_and_close(round)) for round in range(20)]
        """).result(timeout=35)
    successful = {i for ids, _ in result for i in ids}
    stored = {int(fields[b":order_id"]) for _, fields in redis_client.xrange(STREAM)}
    assert successful <= stored
    assert not any(waiting for _, waiting in result)


def test_fork_after_a_plain_hook(service, redis_client):
    """The threads for hooks do not exist in the forked process"""
    service.run_client("""
        import os

        @bus.client.before_event_sent()
        def hook(event_message, client):
            pass

        bus.my.shop.order_placed.fire(order_id=1)
        child = os.fork()
        if not child:
            record("child", outcome=attempt(bus.my.shop.order_placed.fire, order_id=2))
            os._exit(0)
        os.waitpid(child, 0)
        """)
    assert service.records("child")[0]["outcome"] == "ok"
    assert redis_client.xlen(STREAM) == 2


def test_threads_share_an_event_loop(service, redis_client):
    """One after the other, while the main thread uses the bus too"""
    result = service.run_client("""
        loop = asyncio.new_event_loop()
        result = []

        def fire(i):
            try:
                loop.run_until_complete(bus.my.shop.order_placed.fire_async(order_id=i))
            except Exception as e:
                result.append(repr(e))

        for i in range(40):
            thread = threading.Thread(target=fire, args=[i])
            thread.start()
            thread.join()
            bus.my.shop.order_placed.fire(order_id=i)
        """)
    assert result == []
    assert redis_client.xlen(STREAM) == 80
