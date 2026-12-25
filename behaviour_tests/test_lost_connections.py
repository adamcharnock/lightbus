"""Workers and clients while Redis restarts, is down, or drops connections"""

import json
import time
from signal import SIGCONT, SIGSTOP

import pytest
import redis

from harness import RedisServer, wait_for
from test_events import LISTENER, METADATA, SLOW_LISTENER, STREAM, fire, order_ids, pending


@pytest.fixture
def worker(service, wait_until_listening):
    worker = service.start_worker(LISTENER)
    wait_until_listening(events=1, rpcs=1)
    return worker


def config_with_retries(service, timeout=15):
    config = service.config(send_retry_timeout=timeout)
    config["apis"]["default"]["event_fire_timeout"] = timeout + 5
    return config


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


@pytest.mark.fixed_after_1_3_0a6
def test_connections_dropped_during_acknowledgement(
    service, redis_server, redis_client, wait_until_listening
):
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
    wait_for(lambda: pending(redis_client) == 0)
    assert order_ids(service.records("handled")) == [1]
    assert worker.stop() == 0


@pytest.mark.fixed_after_1_3_0a6
def test_redis_down_at_end_of_handling(service, redis_server, redis_client, wait_until_listening):
    """The worker acknowledges the event when Redis is back"""
    worker = service.start_worker(SLOW_LISTENER)
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1))
    service.wait_for_records("started")
    redis_server.stop()
    service.release("1")
    wait_for(lambda: "connection refused while acknowledging events" in worker.output)
    redis_server.start()
    wait_for(lambda: pending(redis_client) == 0)
    assert order_ids(service.records("handled")) == [1]
    assert worker.stop() == 0


@pytest.mark.fixed_after_1_3_0a6
def test_stop_while_redis_is_down(service, redis_server, redis_client, wait_until_listening):
    """The worker does not wait for Redis, so the event is handled again after a restart"""
    worker = service.start_worker(SLOW_LISTENER)
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1))
    service.wait_for_records("started")
    redis_server.stop()
    service.release("1")
    wait_for(lambda: "connection refused while acknowledging events" in worker.output)
    worker.signal()
    worker.wait(timeout=5)
    redis_server.start()
    assert pending(redis_client) == 1
    service.start_worker(SLOW_LISTENER)
    assert order_ids(service.wait_for_records("handled", 2)) == [1, 1]
    wait_for(lambda: pending(redis_client) == 0)


@pytest.mark.fixed_after_1_3_0a6
def test_redis_down_while_reclaiming(service, redis_server, wait_until_listening):
    worker = service.start_worker(LISTENER, config=service.config(reclaim_interval=0.1))
    wait_until_listening(events=1, rpcs=1)
    redis_server.stop()
    with pytest.raises(AssertionError):
        worker.wait(timeout=2)
    redis_server.start()
    assert_works(service, wait_until_listening)


@pytest.mark.fixed_after_1_3_0a6
@pytest.mark.parametrize("problem", ["no address", "two addresses which refuse"])
def test_other_errors_of_the_network(service, redis_server, redis_client, problem):
    redis_server.url = redis_server.url.replace("127.0.0.1", "localhost")
    worker = service.start_worker("""
        import socket

        bus = lightbus.create()
        bus.client.register_api(ShopApi())
        lookup = socket.getaddrinfo

        def getaddrinfo(host, *args, **kwargs):
            if is_released("broken") and not is_released("repaired"):
                if PROBLEM == "no address":
                    raise socket.gaierror(-3, "Temporary failure in name resolution")
                return [a for ip in ("::1", "127.0.0.1") for a in lookup(ip, 1, *args[1:], **kwargs)]
            return lookup("127.0.0.1", *args, **kwargs)

        socket.getaddrinfo = getaddrinfo

        @bus.client.on_start()
        def on_start(**kwargs):
            bus.my.shop.order_placed.listen(handle, listener_name="handle")

        def handle(event, order_id):
            record("handled", order_id=order_id)
        """.replace("PROBLEM", repr(problem)))
    wait_for(lambda: redis_server.blocked_on("xreadgroup") and redis_server.blocked_on("blpop"))
    service.release("broken")
    redis_server.drop_connections()
    with pytest.raises(AssertionError):
        worker.wait(timeout=3)
    service.release("repaired")
    redis_client.xadd(
        STREAM,
        {**METADATA, ":order_id": "1"},
    )
    assert order_ids(service.wait_for_records("handled", timeout=15)) == [1]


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
    """The worker stops: at once, or with Redis 6.2 and before at the next event

    It must not go on with a new group, as that would miss the events sent in between.
    """
    redis_client.flushall()
    redis_client.xadd(STREAM, {"": ""})
    assert worker.wait() == 1
    # The second is from Redis 7.0
    assert "NOGROUP" in worker.output or "the stream key no longer exists" in worker.output
    service.start_worker(LISTENER)
    assert_works(service, wait_until_listening)


@pytest.mark.parametrize("reclaim_interval", [0.2, 60])
def test_two_workers_with_the_same_name(
    service, redis_server, redis_client, wait_until_listening, reclaim_interval
):
    """A mistake, but neither of them blocks the other, or asks Redis without a pause"""
    config = service.config(reclaim_interval=reclaim_interval)
    workers = [service.start_worker(SLOW_LISTENER, config=config) for _ in range(2)]
    wait_until_listening(events=2, rpcs=2)
    service.run_client(fire(1))
    service.wait_for_records("started")

    # Now the other one takes the event too, as it seems to be its own
    def other_one_has_started():
        # It does not notice this if it happens to be between two commands
        redis_server.drop_connections()
        time.sleep(1.5)
        return len(service.records("started")) == 2

    wait_for(other_one_has_started)
    commands = redis_client.info("stats")["total_commands_processed"]
    time.sleep(2)
    assert redis_client.info("stats")["total_commands_processed"] - commands < 100

    for i in range(1, 21):
        service.release(str(i))
    service.run_client(fire(*range(2, 21)))
    wait_for(lambda: set(order_ids(service.records("handled"))) == set(range(1, 21)))
    wait_for(lambda: pending(redis_client) == 0)
    assert len(service.records("handled")) <= 22
    assert [w.stop() for w in workers] == [0, 0]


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
@pytest.mark.fixed_after_1_3_0a6
def test_error_is_raised_once(service, redis_server, worker, wait_until_listening):
    """The next calls succeed, once Redis is there again"""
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
    assert client.result() == ["ConnectionRefusedError"] + ["ok"] * 4
    assert order_ids(service.wait_for_records("handled", 4)) == [0, 1, 2, 3]


def test_client_after_dropped_connections(service, redis_server, worker, wait_until_listening):
    client = service.start_client("""
        bus.my.shop.add(a=1, b=2)
        record("called")
        wait_until_released("dropped")
        result = [attempt(bus.my.shop.order_placed.fire, order_id=1), attempt(bus.my.shop.add, a=1, b=2)]
        """)
    service.wait_for_records("called")
    # Without this, the worker may be between two commands, and then it does not notice
    wait_until_listening(events=1, rpcs=1)
    redis_server.drop_connections()
    wait_for(lambda: "connection lost while consuming RPCs" in worker.output)
    wait_until_listening(events=1, rpcs=1)
    service.release("dropped")
    assert client.result() == ["ok", "ok"]


def test_connection_dropped_during_call(service, redis_server, worker):
    client = service.start_client("result = attempt(bus.my.shop.wait_for, name='call')")
    service.wait_for_records("wait_for")
    # The client waits for the result
    wait_for(lambda: redis_server.blocked_on("blpop"))
    redis_server.drop_connections()
    # The first is from aioredis, up to 1.3.0a6. The others are from redis-py and the system.
    assert client.result() in ("ConnectionClosedError", "ConnectionError", "ConnectionResetError")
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


@pytest.mark.parametrize("in_loop", [False, True])
def test_event_after_idle_connection_was_closed(service, redis_server, redis_client, in_loop):
    """The first event after a long pause arrives, although Redis closed the connection"""
    client = service.start_client(f"""
        async def main():
            for i in (1, 2, 3):
                await bus.my.shop.order_placed.fire_async(order_id=i)
                record("fired", order_id=i)
                while not is_released(str(i)):
                    await asyncio.sleep(0.01)

        def plain():
            for i in (1, 2, 3):
                bus.my.shop.order_placed.fire(order_id=i)
                record("fired", order_id=i)
                wait_until_released(str(i))

        {"asyncio.get_event_loop().run_until_complete(main())" if in_loop else "plain()"}
        """)
    for i in (1, 2, 3):
        service.wait_for_records("fired", count=i)
        redis_server.drop_connections()
        service.release(str(i))
    client.result()
    # The first message only creates the stream
    assert redis_client.xlen(STREAM) >= 3


@pytest.mark.fixed_after_1_3_0a6
def test_worker_notices_silent_connections(service, network, wait_until_listening):
    """Events and calls arrive again, although nobody told the worker about the failure"""
    service.start_worker(LISTENER)
    wait_until_listening(events=1, rpcs=1)
    network.silence_connections()
    service.run_client(fire(1))
    service.wait_for_records("handled", timeout=30)
    assert service.run_client("result = bus.my.shop.add(a=1, b=2)") == 3


def test_client_recovers_from_silent_connections(service, network, redis_client):
    """A plain client gets an error, and then goes on over a new connection"""
    client = service.start_client("""
        bus.my.shop.order_placed.fire(order_id=1)
        record("fired")
        wait_until_released("silent")
        result = [attempt(bus.my.shop.order_placed.fire, order_id=i) for i in (2, 3, 4)]
        """)
    service.wait_for_records("fired")
    network.silence_connections()
    service.release("silent")
    result = client.result()
    assert result == ["TimeoutError", "ok", "ok"]


@pytest.mark.fixed_after_1_3_0a6
def test_stop_while_the_connection_is_silent(service, network, wait_until_listening):
    """The worker cannot acknowledge the event, but it must not wait for so long that it is killed"""
    worker = service.start_worker(SLOW_LISTENER)
    wait_until_listening(events=1)
    # The connection for acknowledging opens with the first event
    service.release(1)
    service.run_client(fire(1, 2))
    service.wait_for_records("started", 2)
    network.silence_connections()
    worker.signal()
    service.release(2)
    # As patient as Docker
    worker.wait(timeout=9)


SLOW_PROCEDURE = """
class SlowApi(lightbus.Api):
    class Meta:
        name = "my.slow"

    def get(self, size: int) -> str:
        record("called")
        wait_until_released("get")
        return "x" * size

bus = lightbus.create()
bus.client.register_api(ShopApi())
bus.client.register_api(SlowApi())
"""
CALL = """
try:
    result = len(bus.my.slow.get(size={}))
except Exception as e:
    result = type(e).__name__
"""


def with_rpc_timeout(config, seconds):
    options = config["apis"]["default"]
    options["rpc_timeout"] = options["rpc_transport"]["redis"]["rpc_timeout"] = seconds
    return config


def test_stop_while_redis_stands_still(service, redis_server, wait_until_listening):
    """The caller gets the result of the last call, once Redis goes on"""
    config = with_rpc_timeout(service.config(), 20)
    worker = service.start_worker(SLOW_PROCEDURE, config=config)
    wait_until_listening(rpcs=1)
    client = service.start_client(CALL.format(3), config=config)
    service.wait_for_records("called")
    redis_server.process.send_signal(SIGSTOP)
    try:
        worker.signal()
        service.release("get")
        time.sleep(6.5)
    finally:
        redis_server.process.send_signal(SIGCONT)
    assert client.result() == 3
    assert worker.wait() == 0


@pytest.mark.fixed_after_1_3_0a6
def test_stop_while_a_result_cannot_be_sent(service, network, redis_server, wait_until_listening):
    """The call was in order, so the caller gets no other error than after any lost connection"""
    network.set_up(redis_server, silent_at="LPUSH")
    service.redis_url = network.url
    worker = service.start_worker(SLOW_PROCEDURE, config=with_rpc_timeout(service.config(), 12))
    wait_until_listening(rpcs=1)
    service.redis_url = redis_server.url
    client = service.start_client(CALL.format(3), config=with_rpc_timeout(service.config(), 12))
    service.wait_for_records("called")
    worker.signal()
    service.release("get")
    # As patient as Docker
    worker.wait(timeout=9.5)
    assert "Could not send the result of my.slow.get" in worker.output
    assert client.result() == "LightbusTimeout"


@pytest.mark.fixed_after_1_3_0a6
def test_silence_while_sending_a_large_result(service, network, redis_server, wait_until_listening):
    """The worker soon goes on with the next call"""
    network.set_up(redis_server, silent_at="LPUSH")
    service.redis_url = network.url
    service.start_worker(SLOW_PROCEDURE, config=with_rpc_timeout(service.config(), 30))
    wait_until_listening(rpcs=1)
    service.release("get")
    service.redis_url = redis_server.url
    config = with_rpc_timeout(service.config(), 30)
    client = service.start_client(CALL.format(500_000), config=config)
    service.wait_for_records("called")
    started_at = time.monotonic()
    assert service.run_client("result = bus.my.shop.add(a=1, b=2)", config=config) == 3
    assert time.monotonic() - started_at < 20
    assert client.result() == 500_000


@pytest.mark.fixed_after_1_3_0a6
def test_silence_while_joining_the_group(service, network, redis_server, wait_until_listening):
    network.set_up(redis_server, silent_at="XGROUP")
    service.start_worker(LISTENER)
    wait_for(lambda: redis_server.blocked_on("xreadgroup"), timeout=30)
    assert_works(service, wait_until_listening)


def test_events_which_take_long_to_arrive(service, network, redis_server, redis_client):
    """For longer than a worker waits for a sign of life"""
    for i in range(10):
        event = {":order_id": str(i), ":note": json.dumps("x" * 300_000)}
        redis_client.xadd(STREAM, {**METADATA, "id": str(i), **event})
    network.set_up(redis_server, bytes_per_second=230_000)
    worker = service.start_worker("""
bus = lightbus.create()

@bus.client.on_start()
def on_start(**kwargs):
    bus.my.shop.order_placed.listen(handle, listener_name="handle", bus_options={"since": "0"})

def handle(event, order_id, note):
    record("handled", order_id=order_id)
""")
    assert order_ids(service.wait_for_records("handled", 10, timeout=30)) == list(range(10))
    assert "Redis connection lost" not in worker.output


def test_result_which_takes_long_to_send(service, network, redis_server, wait_until_listening):
    """For longer than a worker otherwise waits for Redis. It is sent once, and then the worker goes on."""

    def config(redis_url):
        service.redis_url = redis_url
        config = service.config()
        for options in (
            config["apis"]["default"],
            config["apis"]["default"]["rpc_transport"]["redis"],
        ):
            options["rpc_timeout"] = 30
        return config

    network.set_up(redis_server, bytes_per_second=200_000)
    worker = service.start_worker(
        """
class LargeApi(lightbus.Api):
    class Meta:
        name = "my.large"

    def get(self) -> str:
        return "x" * 2_600_000

bus = lightbus.create()
bus.client.register_api(ShopApi())
bus.client.register_api(LargeApi())
""",
        config=config(network.url),
    )
    wait_until_listening(rpcs=1)
    client = service.start_client(
        "result = [len(bus.my.large.get()), bus.my.shop.add(a=1, b=2)]",
        config=config(redis_server.url),
    )
    assert client.result() == [2_600_000, 3]
    assert "Redis connection lost" not in worker.output


@pytest.fixture
def replica(tmp_path, redis_server):
    server = RedisServer(tmp_path / "replica", "--replicaof", "127.0.0.1", str(redis_server.port))
    server.start()
    wait_for(lambda: server.client.info("replication")["master_link_status"] == "up")
    yield server
    server.stop()


def fail_over(network, former, new):
    """Swap the roles. As with a name in the DNS, only new connections lead to the new primary."""
    wait_for(
        lambda: former.client.info("replication")["master_repl_offset"]
        == new.client.info("replication")["master_repl_offset"]
    )
    new.client.replicaof("NO", "ONE")
    former.client.replicaof("127.0.0.1", new.port)
    network.set_up(new)


@pytest.mark.fixed_after_1_3_0a6
def test_failover_during_handling(service, network, redis_server, replica, wait_until_listening):
    """The former primary goes on as a replica, and does not close the connections"""
    worker = service.start_worker(SLOW_LISTENER)
    wait_until_listening(events=1)
    service.run_client(fire(1))
    service.wait_for_records("started")
    fail_over(network, redis_server, replica)
    service.release(1)
    service.wait_for_records("handled")
    service.run_client(fire(2))
    service.release(2)
    wait_for(lambda: 2 in order_ids(service.records("handled")), timeout=20)
    assert worker.is_running()


@pytest.mark.fixed_after_1_3_0a6
@pytest.mark.parametrize("with_retries", [False, True])
def test_failover_in_a_client(service, network, redis_server, replica, with_retries):
    client = service.start_client(
        """
        bus.my.shop.order_placed.fire(order_id=1)
        record("fired")
        wait_until_released("failover")
        result = [attempt(bus.my.shop.order_placed.fire, order_id=i) for i in (2, 3)]
        """,
        config=config_with_retries(service) if with_retries else None,
    )
    service.wait_for_records("fired")
    fail_over(network, redis_server, replica)
    service.release("failover")
    assert client.result() == ["ok" if with_retries else "ReadOnlyError", "ok"]
    assert replica.client.xlen(STREAM) == (3 if with_retries else 2)


FIRE_WHILE_DOWN = """
bus.my.shop.order_placed.fire(order_id=1)
record("fired")
wait_until_released("down")
started_at = time.monotonic()
result = attempt(bus.my.shop.order_placed.fire, order_id=2), time.monotonic() - started_at
"""


@pytest.mark.fixed_after_1_3_0a6
def test_event_is_sent_once_redis_is_back(service, redis_server, redis_client):
    client = service.start_client(FIRE_WHILE_DOWN, config=config_with_retries(service))
    service.wait_for_records("fired")
    redis_server.stop()
    service.release("down")
    wait_for(lambda: "Will try again for up to 15 seconds" in client.output)
    redis_server.start()
    assert client.result()[0] == "ok"
    assert [f[b":order_id"] for _, f in redis_client.xrange(STREAM)][-1] == b"2"


@pytest.mark.fixed_after_1_3_0a6
def test_sending_an_event_is_given_up(service, redis_server):
    client = service.start_client(FIRE_WHILE_DOWN, config=config_with_retries(service, timeout=2))
    service.wait_for_records("fired")
    redis_server.stop()
    service.release("down")
    result, seconds = client.result()
    assert result == "ConnectionRefusedError"
    assert 2 <= seconds < 4


@pytest.mark.fixed_after_1_3_0a6
def test_event_which_may_have_arrived_is_not_sent_again(service, network, redis_client):
    client = service.start_client(FIRE_WHILE_DOWN, config=config_with_retries(service))
    service.wait_for_records("fired")
    network.lose_answer_to_next_call()
    time.sleep(0.2)
    service.release("down")
    assert client.result()[0] == "ConnectionError"
    assert redis_client.xlen(STREAM) == 2
