"""Workers and clients while Redis restarts, is down, or drops connections"""
import pytest

from harness import wait_for
from test_events import LISTENER, SLOW_LISTENER, STREAM, fire, order_ids, pending

@pytest.fixture
def worker(service, wait_until_listening):
    worker = service.start_worker(LISTENER)
    wait_until_listening(events=1, rpcs=1)
    return worker


def assert_works(service, wait_until_listening):
    wait_until_listening(events=1, rpcs=1)
    service.run_client("result = bus.my.shop.add(a=1, b=2)\n" + fire(1))
    assert order_ids(service.wait_for_records("handled")) == [1]


def test_connections_dropped(service, redis_server, worker, wait_until_listening):
    redis_server.drop_connections()
    wait_for(lambda: "connection lost while consuming events" in worker.output)
    wait_for(lambda: "connection lost while consuming RPCs" in worker.output)
    assert_works(service, wait_until_listening)


def test_redis_restarts(service, redis_server, worker, wait_until_listening):
    redis_server.stop()
    wait_for(lambda: "connection refused while consuming events" in worker.output)
    redis_server.start()
    assert_works(service, wait_until_listening)


def test_connections_dropped_during_handling(
    service, redis_server, redis_client, wait_until_listening
):
    """The event is acknowledged over a new connection"""
    service.start_worker(SLOW_LISTENER)
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1))
    service.wait_for_records("started")
    redis_server.drop_connections()
    service.release("1")
    wait_for(lambda: pending(redis_client) == 0)
    assert order_ids(service.records("started")) == [1]


@pytest.mark.questionable
def test_redis_down_at_end_of_handling(service, redis_server, redis_client, wait_until_listening):
    """The worker stops, and the event is handled again after a restart"""
    worker = service.start_worker(SLOW_LISTENER)
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1))
    service.wait_for_records("started")
    redis_server.stop()
    service.release("1")
    assert worker.wait() == 1
    assert "ConnectionRefusedError" in worker.output
    redis_server.start()
    assert pending(redis_client) == 1
    service.start_worker(SLOW_LISTENER)
    assert order_ids(service.wait_for_records("handled", 2)) == [1, 1]
    wait_for(lambda: pending(redis_client) == 0)


@pytest.mark.questionable
def test_redis_down_while_reclaiming(service, redis_server, wait_until_listening):
    """The worker stops if Redis is down when it looks for abandoned events, every minute"""
    worker = service.start_worker(LISTENER, config=service.config(reclaim_interval=1))
    wait_until_listening(events=1, rpcs=1)
    redis_server.stop()
    assert worker.wait() == 1
    assert "in reclaim_loop" in worker.output


def test_redis_down_at_start(service, redis_server):
    redis_server.stop()
    worker = service.start_worker(LISTENER)
    assert worker.wait() == 1
    assert "ConnectionRefusedError" in worker.output


@pytest.mark.questionable
def test_redis_loses_its_data(service, redis_client, worker, wait_until_listening):
    """The worker stops, and starts afresh after a restart"""
    redis_client.flushall()
    assert worker.wait() == 1
    assert "NOGROUP" in worker.output
    service.start_worker(LISTENER)
    assert_works(service, wait_until_listening)


def test_client_recovers(service, redis_server, worker, wait_until_listening):
    client = service.start_client(
        """
        result = [attempt(bus.my.shop.order_placed.fire, order_id=1)]
        record("fired")
        wait_until_released("down")
        result += [attempt(bus.my.shop.order_placed.fire, order_id=2) for _ in range(3)]
        record("failed")
        wait_until_released("up")
        result += [attempt(bus.my.shop.order_placed.fire, order_id=3) for _ in range(3)]
        result += [attempt(bus.my.shop.add, a=1, b=2)]
        """
    )
    service.wait_for_records("fired")
    redis_server.stop()
    service.release("down")
    service.wait_for_records("failed")
    redis_server.start()
    wait_until_listening(events=1, rpcs=1)
    service.release("up")
    assert client.result() == ["ok"] + ["ConnectionRefusedError"] * 3 + ["ok"] * 4
    assert order_ids(service.wait_for_records("handled", 4)) == [1, 3, 3, 3]


@pytest.mark.questionable
def test_old_errors_come_back(service, redis_server, worker, wait_until_listening):
    """After a failed call the client has old errors left, and raises them after later successes"""
    client = service.start_client(
        """
        bus.my.shop.add(a=1, b=2)
        record("called")
        wait_until_released("down")
        result = [attempt(bus.my.shop.add, a=1, b=2)]
        record("failed")
        wait_until_released("up")
        result += [attempt(bus.my.shop.order_placed.fire, order_id=i) for i in range(4)]
        """
    )
    service.wait_for_records("called")
    redis_server.stop()
    service.release("down")
    service.wait_for_records("failed")
    redis_server.start()
    wait_until_listening(events=1, rpcs=1)
    service.release("up")
    assert client.result() == ["ConnectionRefusedError"] * 3 + ["ok"] * 2
    assert order_ids(service.wait_for_records("handled", 4)) == [0, 1, 2, 3]


def test_client_after_dropped_connections(service, redis_server, worker, wait_until_listening):
    client = service.start_client(
        """
        bus.my.shop.add(a=1, b=2)
        record("called")
        wait_until_released("dropped")
        result = [attempt(bus.my.shop.order_placed.fire, order_id=1), attempt(bus.my.shop.add, a=1, b=2)]
        """
    )
    service.wait_for_records("called")
    redis_server.drop_connections()
    wait_for(lambda: "connection lost while consuming RPCs" in worker.output)
    wait_until_listening(events=1, rpcs=1)
    service.release("dropped")
    assert client.result() == ["ok", "ok"]


def test_connection_dropped_during_call(service, redis_server, worker):
    client = service.start_client(
        "result = attempt(bus.my.shop.wait_for, name='call')"
    )
    service.wait_for_records("wait_for")
    redis_server.drop_connections()
    assert client.result() == "ConnectionClosedError"
    service.release("call")
