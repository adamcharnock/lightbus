"""Workers and clients while Redis restarts, is down, or drops connections"""

import pytest
import redis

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
def test_connections_dropped_during_acknowledgement(
    service, redis_server, redis_client, wait_until_listening
):
    """The worker stops, although Redis is there all the time"""
    worker = service.start_worker(SLOW_LISTENER)
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1))
    service.wait_for_records("started")
    try:
        redis_client.client_pause(60_000, all=False)
    except redis.ResponseError:
        pytest.skip("Redis is too old to pause writes only")
    service.release("1")
    wait_for(lambda: redis_server.blocked_on("xack"), message="acknowledgement")
    redis_server.drop_connections()
    redis_client.client_unpause()
    assert worker.wait() == 1
    assert "PipelineError" in worker.output or "redis.exceptions.ConnectionError" in worker.output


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


def test_redis_is_replaced_by_an_empty_one(service, redis_server, worker, wait_until_listening):
    """The worker starts afresh, with events sent after it has reconnected"""
    redis_server.stop()
    redis_server.delete_data()
    wait_for(lambda: "connection refused while consuming events" in worker.output)
    redis_server.start()
    assert_works(service, wait_until_listening)


@pytest.mark.questionable
def test_redis_is_emptied(service, redis_client, worker, wait_until_listening):
    """The worker stops: at once, or with older versions of Redis at the next event"""
    redis_client.flushall()
    redis_client.xadd(STREAM, {"": ""})
    assert worker.wait() == 1
    assert "NOGROUP" in worker.output
    service.start_worker(LISTENER)
    assert_works(service, wait_until_listening)


def test_client_recovers(service, redis_server, redis_client, worker, wait_until_listening):
    client = service.start_client("""
        result = [attempt(bus.my.shop.order_placed.fire, order_id=1)]
        record("fired")
        wait_until_released("down")
        result += [attempt(bus.my.shop.order_placed.fire, order_id=2) for _ in range(3)]
        record("failed")
        wait_until_released("up")
        result += [attempt(bus.my.shop.order_placed.fire, order_id=3) for _ in range(3)]
        result += [attempt(bus.my.shop.add, a=1, b=2)]
        """)
    service.wait_for_records("handled")
    wait_for(lambda: pending(redis_client) == 0)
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
    client = service.start_client("""
        bus.my.shop.add(a=1, b=2)
        record("called")
        wait_until_released("down")
        result = [attempt(bus.my.shop.add, a=1, b=2)]
        record("failed")
        wait_until_released("up")
        result += [attempt(bus.my.shop.order_placed.fire, order_id=i) for i in range(4)]
        """)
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
    client = service.start_client("""
        bus.my.shop.add(a=1, b=2)
        record("called")
        wait_until_released("dropped")
        result = [attempt(bus.my.shop.order_placed.fire, order_id=1), attempt(bus.my.shop.add, a=1, b=2)]
        """)
    service.wait_for_records("called")
    redis_server.drop_connections()
    wait_for(lambda: "connection lost while consuming RPCs" in worker.output)
    wait_until_listening(events=1, rpcs=1)
    service.release("dropped")
    assert client.result() == ["ok", "ok"]


def test_connection_dropped_during_call(service, redis_server, worker):
    client = service.start_client("result = attempt(bus.my.shop.wait_for, name='call')")
    service.wait_for_records("wait_for")
    redis_server.drop_connections()
    # The first is from aioredis, up to 1.3.0a6. The second is from redis-py.
    assert client.result() in ("ConnectionClosedError", "ConnectionError")
    service.release("call")


@pytest.mark.parametrize("password", ["right", "wrong"])
def test_password(service, redis_server, redis_client, wait_until_listening, password):
    redis_server.url = redis_server.url.replace("redis://", f"redis://:{password}@")
    redis_client.config_set("requirepass", "right")
    redis_client.connection_pool.connection_kwargs["password"] = "right"
    redis_client.connection_pool.reset()
    worker = service.start_worker(LISTENER)
    if password == "wrong":
        assert worker.wait() == 1
    else:
        assert_works(service, wait_until_listening)


def test_password_is_changed(service, redis_client, worker):
    """The worker does not try again for ever with a password which Redis refuses"""
    redis_client.config_set("requirepass", "new")
    redis_client.connection_pool.connection_kwargs["password"] = "new"
    redis_client.connection_pool.reset()
    redis_client.execute_command("CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes")
    assert worker.wait() == 1
