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


@pytest.mark.questionable
def test_worker_with_busy_thread_does_not_stop(service, redis_client, wait_until_listening):
    """The shutdown fails while a plain function handles an event. Only a second signal helps."""
    worker = service.start_worker(BUS_MODULE)
    wait_until_listening(events=1, rpcs=1)
    service.run_client("bus.my.shop.order_placed.fire(order_id=1)")
    service.wait_for_records("started")
    worker.signal()
    wait_for(lambda: "RuntimeError: Set changed size during iteration" in worker.output)
    service.release("handler")
    service.run_client("bus.my.shop.order_placed.fire(order_id=2)")
    service.wait_for_records("handled", 2)
    wait_for(lambda: redis_client.xpending(STREAM, "shop-handle")["pending"] == 0)
    assert worker.is_running()
    assert not service.records("on_stop")
    assert worker.stop() == -SIGTERM


@pytest.mark.questionable
def test_plain_stop_hook_does_not_run(service, wait_until_listening):
    """Threads are shut down before the hook is called, so the worker stops with an error"""
    worker = service.start_worker(BUS_MODULE.replace("async def on_stop", "def on_stop"))
    wait_until_listening(events=1, rpcs=1)
    assert worker.stop() == 1
    assert "LightbusShutdownInProgress" in worker.output
    assert not service.records("on_stop")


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
    worker = service.start_worker(
        """
        bus = lightbus.create()
        bus.client.register_api(ShopApi())

        @bus.client.on_start()
        def on_start(**kwargs):
            bus.my.shop.order_placed.listen(handle, listener_name="handle")

        def handle(event, order_id):
            bus.my.shop.order_shipped.fire(order_id=order_id)
            record("handled")
        """
    )
    wait_until_listening(events=1, rpcs=1)
    service.run_client("for i in range(20): bus.my.shop.order_placed.fire(order_id=i)")
    service.wait_for_records("handled", 20)
    assert worker.stop() == 0
    assert "Traceback" not in worker.output


@pytest.mark.parametrize("define", ["def", "async def"])
@pytest.mark.parametrize("hook", ["on_start", "before_worker_start"])
def test_error_in_start_hook_stops_the_worker(service, define, hook):
    worker = service.start_worker(
        f"""
        bus = lightbus.create()

        @bus.client.{hook}()
        {define} on_start(**kwargs):
            raise ValueError("Cannot start")
        """
    )
    assert worker.wait() == 1
    assert "ValueError: Cannot start" in worker.output


def test_client_closes_its_connections(service, redis_client):
    client = service.start_client(
        """
        bus.my.shop.order_placed.fire(order_id=1)
        bus.client.close()
        try:
            bus.client.close()
        except lightbus.exceptions.BusAlreadyClosed:
            record("closed")
        wait_until_released("client")
        import os
        os._exit(0)
        """
    )
    service.wait_for_records("closed")
    others = lambda: len(redis_client.client_list()) - 1
    wait_for(lambda: others() == 0, message="connections to close")
    service.release("client")
    client.wait()


def test_client_exits_without_close(service):
    client = service.start_client(
        """
        bus.my.shop.order_placed.fire(order_id=1)
        record("fired")
        sys.exit(3)
        """
    )
    assert client.wait() == 3
    assert "Traceback" not in client.output
