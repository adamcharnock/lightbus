"""Workers in which something fails: they carry on or they stop, but they are never silent"""

import sys
from signal import SIGTERM

import pytest

from harness import wait_for

STREAM = "my.shop.*:stream"

rework = pytest.mark.xfail(strict=True, reason="Needs the rework of the internals")
fixed = pytest.mark.fixed_after_1_3_0a6

START = """
bus = lightbus.create()
bus.client.register_api(ShopApi())
"""
LISTENER = START + """
@bus.client.on_start()
def on_start(**kwargs):
    bus.my.shop.order_placed.listen(handle, listener_name="handle")
"""


def fire(*order_ids):
    return f"for i in {order_ids}: bus.my.shop.order_placed.fire(order_id=i)"


def pending(redis_client):
    return redis_client.xpending(STREAM, "shop-handle")["pending"]


def order_ids(records):
    return [r["order_id"] for r in records]


# Handlers


@fixed
@rework
def test_failed_fire_in_async_handler(service, redis_client, wait_until_listening):
    """Redis is full: it refuses new events, but takes acknowledgements. The event is not lost."""
    worker = service.start_worker(LISTENER + """
async def handle(event, order_id):
    record("started", order_id=order_id)
    while not is_released("full"):
        await asyncio.sleep(0.01)
    await bus.my.shop.order_shipped.fire_async(order_id=order_id)
    record("fired", order_id=order_id)

@bus.client.on_stop()
async def on_stop(**kwargs):
    await asyncio.sleep(0.3)
""")
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1))
    service.wait_for_records("started")
    redis_client.config_set("maxmemory", 1)
    service.release("full")
    assert worker.wait() == 1
    assert "when used memory > 'maxmemory'" in worker.output
    assert not service.records("fired")
    assert pending(redis_client) == 1


@fixed
@rework
def test_async_handler_catches_error(service, redis_client, wait_until_listening):
    """The worker carries on, as it does with a plain function"""
    worker = service.start_worker(
        LISTENER + """
bus.client.register_api(OtherApi())

async def handle(event, order_id):
    try:
        await bus.my.other.happened.fire_async(n=1)
    except ConnectionRefusedError:
        record("caught", order_id=order_id)
    try:
        await bus.my.other.ping.call_async()
    except ConnectionRefusedError:
        record("caught", order_id=order_id)
    record("handled", order_id=order_id)
""",
        config=service.config_with_other_api_unreachable(),
    )
    wait_until_listening(events=1)
    service.run_client(fire(1, 2))
    assert order_ids(service.wait_for_records("handled", 2)) == [1, 2]
    assert order_ids(service.records("caught")) == [1, 1, 2, 2]
    wait_for(lambda: pending(redis_client) == 0)
    assert worker.is_running()


@fixed
@rework
def test_handler_awaits_a_cancelled_task(service, redis_client, wait_until_listening):
    """This is an error like any other. The listener must not end in silence."""
    worker = service.start_worker(LISTENER + """
async def handle(event, order_id):
    task = asyncio.ensure_future(asyncio.sleep(9))
    task.cancel()
    await task
""")
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1))
    assert worker.wait() == 1
    assert "CancelledError" in worker.output
    assert pending(redis_client) == 1


@pytest.mark.xfail(sys.version_info < (3, 12), strict=True, reason="Needs the rework")
def test_stop_iteration_in_plain_handler(service, redis_client, wait_until_listening):
    """Such as next() without a default. Asyncio cannot pass on this type of error."""
    worker = service.start_worker(LISTENER + """
def handle(event, order_id):
    next(iter([]))
""")
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1))
    assert worker.wait() == 1
    assert "StopIteration" in worker.output
    assert pending(redis_client) == 1


@fixed
@rework
@pytest.mark.parametrize(
    "handler",
    [
        """
def decorate(function):
    def decorated(*args, **kwargs):
        return function(*args, **kwargs)
    return decorated

@decorate
async def handle(event, order_id):
    record("handled", order_id=order_id)
""",
        """
class Handler:
    async def __call__(self, event, order_id):
        record("handled", order_id=order_id)

handle = Handler()
""",
    ],
    ids=["decorated", "object"],
)
def test_handler_which_returns_a_coroutine(service, redis_client, wait_until_listening, handler):
    """Lightbus cannot see beforehand that these are async"""
    service.start_worker(LISTENER + handler)
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1, 2))
    assert order_ids(service.wait_for_records("handled", 2, timeout=5)) == [1, 2]


# Hooks and plugins


@fixed
@rework
def test_hook_uses_its_client(service, wait_until_listening):
    """The hook runs in the main thread, also after other threads have used the bus"""
    service.start_worker(LISTENER + """
def handle(event, order_id):
    bus.my.shop.order_shipped.fire(order_id=order_id)
    record("handled", order_id=order_id)

@bus.client.before_event_execution()
async def hook(event_message, client):
    await client.fire_event("my.shop", "order_shipped", {"order_id": 0})
""")
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1, 2, 3))
    assert order_ids(service.wait_for_records("handled", 3, timeout=5)) == [1, 2, 3]


@fixed
@rework
def test_metrics_plugin_and_handler_which_fires(service, wait_until_listening):
    config = service.config()
    config["plugins"] = {"internal_metrics": {"enabled": True}}
    service.start_worker(
        LISTENER + """
def handle(event, order_id):
    bus.my.shop.order_shipped.fire(order_id=order_id)
    record("handled", order_id=order_id)
""",
        config=config,
    )
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1, 2, 3))
    assert order_ids(service.wait_for_records("handled", 3, timeout=5)) == [1, 2, 3]


@fixed
@rework
def test_plain_start_hook_uses_the_bus(service, redis_client, wait_until_listening):
    service.start_worker(
        "bus = lightbus.create()\nbus.client.register_api(OtherApi())", module="other"
    )
    wait_until_listening(rpcs=1)
    service.start_worker(START + """
@bus.client.on_start()
def on_start(**kwargs):
    started = time.time()
    bus.my.shop.order_placed.fire(order_id=1)
    record("done", answer=bus.my.other.ping(), seconds=time.time() - started)
""")
    [record] = service.wait_for_records("done", timeout=20)
    assert record["answer"] == "pong"
    assert record["seconds"] < 2
    assert redis_client.xlen(STREAM) == 1


# Stopping


@fixed
@rework
def test_no_work_while_stop_hooks_run(service, redis_client, wait_until_listening):
    """The hooks may close what the handlers need, such as a database"""
    worker = service.start_worker(LISTENER + """
async def handle(event, order_id):
    record("handled", order_id=order_id)

@bus.client.on_stop()
async def on_stop(**kwargs):
    record("stopping")
    while not is_released("hook"):
        await asyncio.sleep(0.01)
    # The hook itself can still use the bus
    await bus.my.shop.order_shipped.fire_async(order_id=2)
""")
    wait_until_listening(events=1, rpcs=1)
    worker.signal()
    service.wait_for_records("stopping")
    service.run_client(fire(1))
    # Long enough for a listener which still runs
    with pytest.raises(AssertionError):
        service.wait_for_records("handled", timeout=1)
    service.release("hook")
    assert worker.wait() == 0
    assert redis_client.xlen(STREAM) == 2


@fixed
@rework
def test_stop_during_start(service):
    """The hooks for stopping do not run, as those for starting were not completed"""
    worker = service.start_worker(START + """
@bus.client.on_start()
async def on_start(**kwargs):
    record("starting")
    await asyncio.sleep(30)

@bus.client.on_stop()
async def on_stop(**kwargs):
    record("stopping")
""")
    service.wait_for_records("starting")
    assert worker.stop(SIGTERM) == 0
    assert not service.records("stopping")
    assert "Traceback" not in worker.output


@fixed
@rework
def test_redis_away_when_schema_is_refreshed(service, redis_server, wait_until_listening):
    """The worker waits for Redis, as its listeners do"""
    config = service.config()
    config["bus"]["schema"]["ttl"] = 2
    worker = service.start_worker(
        LISTENER + """
def handle(event, order_id):
    record("handled", order_id=order_id)
""",
        config=config,
    )
    wait_until_listening(events=1, rpcs=1)
    redis_server.stop()
    with pytest.raises(AssertionError):
        # It refreshes the schema within this time
        worker.wait(timeout=3)
    redis_server.start()
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1))
    service.wait_for_records("handled")
    assert worker.stop() == 0


@fixed
@rework
def test_handler_requests_shutdown(service, redis_client, wait_until_listening):
    worker = service.start_worker(LISTENER + """
def handle(event, order_id):
    bus.client.request_shutdown()
    record("handled", order_id=order_id)
""")
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1))
    assert worker.wait(timeout=5) == 0
    assert order_ids(service.records("handled")) == [1]
    assert pending(redis_client) == 0
