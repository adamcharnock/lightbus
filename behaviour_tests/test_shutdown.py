"""How workers and clients stop"""

from signal import SIGINT, SIGTERM

import pytest

from harness import wait_for

STREAM = "my.shop.*:stream"
BUS_MODULE = """
bus = lightbus.create()
bus.client.register_api(ShopApi())

@bus.client.on_start()
def on_start(**kwargs):
    bus.my.shop.order_placed.listen(handle, listener_name="handle")

@bus.client.on_stop()
async def on_stop(client):
    record("on_stop")

def handle(event, order_id):
    record("started", order_id=order_id)
    wait_until_released("handler")
    record("handled", order_id=order_id)
"""
ASYNC_HANDLER = """
async def handle(event, order_id):
    record("started", order_id=order_id)
    try:
        await asyncio.sleep(60)
    except asyncio.CancelledError:
        record("cancelled")
        raise
"""


@pytest.mark.parametrize("signal", [SIGTERM, SIGINT])
def test_idle_worker_stops(service, redis_client, wait_until_listening, signal):
    worker = service.start_worker(BUS_MODULE)
    wait_until_listening(events=1, rpcs=1)
    assert worker.stop(signal) == 0
    assert len(service.records("on_stop")) == 1
    assert "Traceback" not in worker.output
    assert redis_client.xinfo_consumers(STREAM, "shop-handle"), "The consumer is kept"


@pytest.mark.fixed_after_1_3_0a6
def test_worker_finishes_handler_in_a_thread(service, redis_client, wait_until_listening):
    """A plain function may finish its event. The worker takes no further events, and stops."""
    worker = service.start_worker(BUS_MODULE)
    wait_until_listening(events=1, rpcs=1)
    service.run_client("for i in range(3): bus.my.shop.order_placed.fire(order_id=i)")
    service.wait_for_records("started")
    worker.signal()
    wait_for(lambda: "Shutdown of listener_user_tpe" in worker.output)
    assert worker.is_running()
    service.release("handler")
    assert worker.wait() == 0
    assert "Traceback" not in worker.output
    assert [r["what"] for r in service.records()] == ["started", "handled", "on_stop"]


@pytest.mark.fixed_after_1_3_0a6
def test_no_event_is_lost_by_restarts(service, redis_client, wait_until_listening):
    """Events keep coming while a busy worker is stopped and started again"""
    bus_module = BUS_MODULE.replace('wait_until_released("handler")', "time.sleep(0.02)")
    bus_module = "import time\n" + bus_module
    worker = service.start_worker(bus_module)
    wait_until_listening(events=1, rpcs=1)
    client = service.start_client("""
        import time
        result = 0
        while not is_released("enough"):
            bus.my.shop.order_placed.fire(order_id=result)
            result += 1
            time.sleep(0.01)
        """)
    for _ in range(5):
        handled = len(service.records("handled"))
        service.wait_for_records("handled", handled + 5)
        assert worker.stop() == 0
        worker = service.start_worker(bus_module)
    service.release("enough")
    fired = set(range(client.result()))
    # On a busy computer there can be many left
    wait_for(lambda: {r["order_id"] for r in service.records("handled")} == fired, timeout=60)
    wait_for(lambda: redis_client.xpending(STREAM, "shop-handle")["pending"] == 0)


@pytest.mark.fixed_after_1_3_0a6
def test_plain_stop_hook(service, wait_until_listening):
    worker = service.start_worker(BUS_MODULE.replace("async def on_stop", "def on_stop"))
    wait_until_listening(events=1, rpcs=1)
    assert worker.stop() == 0
    [record] = service.records("on_stop")
    assert record["thread"].startswith("hook_user_tpe")


def test_worker_cancels_async_handler(service, redis_client, wait_until_listening):
    """The event stays pending, and is handled again after a restart"""
    worker = service.start_worker(BUS_MODULE + ASYNC_HANDLER)
    wait_until_listening(events=1, rpcs=1)
    service.run_client("bus.my.shop.order_placed.fire(order_id=1)")
    service.wait_for_records("started")
    assert worker.stop() == 0
    assert len(service.records("cancelled")) == 1
    assert redis_client.xpending(STREAM, "shop-handle")["pending"] == 1


def test_worker_with_bus_clients_in_threads_stops(service, wait_until_listening):
    """Threads which used the bus have a client of their own, which must be closed too"""
    worker = service.start_worker("""
        bus = lightbus.create()
        bus.client.register_api(ShopApi())

        @bus.client.on_start()
        def on_start(**kwargs):
            bus.my.shop.order_placed.listen(handle, listener_name="handle")

        def handle(event, order_id):
            bus.my.shop.order_shipped.fire(order_id=order_id)
            record("handled")
        """)
    wait_until_listening(events=1, rpcs=1)
    service.run_client("for i in range(20): bus.my.shop.order_placed.fire(order_id=i)")
    service.wait_for_records("handled", 20)
    assert worker.stop() == 0
    assert "Traceback" not in worker.output


@pytest.mark.parametrize("define", ["def", "async def"])
@pytest.mark.parametrize("hook", ["on_start", "before_worker_start"])
def test_error_in_start_hook_stops_the_worker(service, define, hook):
    worker = service.start_worker(f"""
        bus = lightbus.create()

        @bus.client.{hook}()
        {define} on_start(**kwargs):
            raise ValueError("Cannot start")
        """)
    assert worker.wait() == 1
    assert "ValueError: Cannot start" in worker.output


def test_client_closes_its_connections(service, redis_client):
    client = service.start_client("""
        bus.my.shop.order_placed.fire(order_id=1)
        bus.client.close()
        try:
            bus.client.close()
        except lightbus.exceptions.BusAlreadyClosed:
            record("closed")
        wait_until_released("client")
        import os
        os._exit(0)
        """)
    service.wait_for_records("closed")
    others = lambda: len(redis_client.client_list()) - 1
    wait_for(lambda: others() == 0, message="connections to close")
    service.release("client")
    client.wait()


def test_client_exits_without_close(service):
    client = service.start_client("""
        bus.my.shop.order_placed.fire(order_id=1)
        record("fired")
        sys.exit(3)
        """)
    assert client.wait() == 3
    assert "Traceback" not in client.output


def test_other_threads_can_use_the_bus_after_the_worker(service, redis_client):
    """Such as a thread which has to pass on what it received before the worker was told to stop"""
    worker = service.start_worker("""
bus = lightbus.create()
bus.client.register_api(ShopApi())

def fire():
    bus.my.shop.order_placed.fire(order_id=1)
    record("fired")
    wait_until_released("stopped")
    time.sleep(1)
    bus.my.shop.order_placed.fire(order_id=2)

@bus.client.on_start()
def on_start(**kwargs):
    threading.Thread(target=fire).start()

@bus.client.on_stop()
async def on_stop(**kwargs):
    record("stopped")
""")
    service.wait_for_records("fired")
    worker.signal()
    service.wait_for_records("stopped")
    service.release("stopped")
    assert worker.wait() == 0
    assert [e[b":order_id"] for _, e in redis_client.xrange("my.shop.*:stream")] == [b"1", b"2"]


@pytest.mark.fixed_after_1_3_0a6
def test_worker_in_a_thread(service, redis_client):
    """The main thread can use the bus afterwards, and another worker can start"""
    result = service.run_client("""
        class StopApi(lightbus.Api):
            class Meta:
                name = "my.stop"

            async def stop(self) -> int:
                bus.client.request_shutdown()
                return 1

        bus = lightbus.create()
        bus.client.register_api(ShopApi())
        bus.client.register_api(StopApi())
        result = []
        for i in range(2):
            thread = threading.Thread(target=bus.client.run_forever, daemon=True)
            thread.start()
            time.sleep(1.5)
            result.append(attempt(bus.my.stop.stop))
            thread.join(8)
            result.append(thread.is_alive())
            result.append(attempt(bus.my.shop.order_placed.fire, order_id=i))
        """)
    assert result == ["ok", False, "ok"] * 2
    assert redis_client.xlen("my.shop.*:stream") == 2


@pytest.mark.fixed_after_1_3_0a6
def test_no_call_is_lost_when_workers_are_replaced(service, wait_until_listening):
    """Not even one which Redis hands out at the moment when the worker is told to stop"""
    bus_module = "bus = lightbus.create()\nbus.client.register_api(ShopApi())"
    workers = [service.start_worker(bus_module)]
    wait_until_listening(rpcs=1)
    client = service.start_client("""
        from collections import Counter
        from concurrent.futures import ThreadPoolExecutor

        def call(_):
            outcomes = Counter()
            while not is_released("end"):
                outcomes[attempt(bus.my.shop.add, a=1, b=2)] += 1
            return outcomes

        record("calling")
        with ThreadPoolExecutor(6) as pool:
            result = sum(pool.map(call, range(6)), Counter())
        """)
    service.wait_for_records("calling")
    for i in range(8):
        calls = len(service.records("add"))
        workers.append(service.start_worker(bus_module, process_name=f"worker-{i}"))
        service.wait_for_records("add", calls + 100)
        assert workers.pop(0).stop() == 0
    service.release("end")
    assert list(client.result()) == ["ok"]
