"""Calling remote procedures, and serving them from a worker"""

import json
import time
from signal import SIGCONT, SIGSTOP

import pytest

from harness import wait_for

SERVER = """
bus = lightbus.create()
bus.client.register_api(ShopApi())
"""
CALL = """
try:
    result = {call}
except Exception as e:
    result = [type(e).__name__, str(e)]
"""


def with_timeouts(service, api=5, transport=5):
    config = service.config()
    default = config["apis"]["default"]
    default["rpc_timeout"] = api
    default["rpc_transport"]["redis"]["rpc_timeout"] = transport
    default["result_transport"]["redis"]["rpc_timeout"] = transport
    return config


def call_message(procedure="add", kwargs=None, id="call-1"):
    return json.dumps(
        {
            "metadata": {
                "id": id,
                "api_name": "my.shop",
                "procedure_name": procedure,
                "return_path": f"redis+key://my.shop.{procedure}:result:{id}",
            },
            "kwargs": kwargs or {},
        }
    )


# Stored form


def test_stored_call(service, redis_client):
    """Nobody serves the API, so the call stays in the queue and the caller gives up"""
    name, message = service.run_client(
        # Provides the schema, for want of a worker which does so
        "from lightbus.schema.schema import api_to_schema\n"
        "bus.client.schema.local_schemas['my.shop'] = api_to_schema(ShopApi())\n"
        + CALL.format(call="bus.my.shop.add(a=1, b=2)"),
        # A blocking call has a second limit, 1.5 times as long. On a slow machine, less than this
        # leaves too little time in between, and then the error is another one.
        config=with_timeouts(service, api=3, transport=30),
    )
    assert name == "LightbusTimeout"
    assert message.startswith("Timeout when calling RPC my.shop.add after waiting for")
    [call] = redis_client.lrange("my.shop:rpc_queue", 0, -1)
    call_id = json.loads(call)["metadata"]["id"]
    assert call.decode() == (
        '{"kwargs": {"a": 1, "b": 2}, "metadata": {"api_name": "my.shop", '
        f'"id": "{call_id}", "procedure_name": "add", '
        f'"return_path": "redis+key://my.shop.add:result:{call_id}"}}}}'
    )
    assert redis_client.get(f"rpc_expiry_key:{call_id}") == b"1"
    assert 25 < redis_client.ttl(f"rpc_expiry_key:{call_id}") <= 30


def test_stored_result(service, redis_client):
    service.start_worker(SERVER)
    redis_client.set("rpc_expiry_key:call-1", 1)
    redis_client.rpush("my.shop:rpc_queue", call_message(kwargs={"a": 1, "b": 2}))
    key = "my.shop.add:result:call-1"
    wait_for(lambda: redis_client.ttl(key) > 0)
    [result] = redis_client.lrange(key, 0, -1)
    result_id = json.loads(result)["metadata"]["id"]
    assert result.decode() == (
        '{"kwargs": {"result": 3}, "metadata": '
        f'{{"error": false, "id": "{result_id}", "rpc_message_id": "call-1"}}}}'
    )
    assert 50 < redis_client.ttl(key) <= 60
    assert not redis_client.exists("rpc_expiry_key:call-1")


def test_stored_error(service, redis_client):
    service.start_worker(SERVER)
    redis_client.set("rpc_expiry_key:call-1", 1)
    redis_client.rpush("my.shop:rpc_queue", call_message("fail"))
    key = "my.shop.fail:result:call-1"
    wait_for(lambda: redis_client.exists(key))
    [result] = redis_client.lrange(key, 0, -1)
    result = json.loads(result)
    assert result["kwargs"] == {"result": "ValueError('The shop is closed')"}
    assert result["metadata"]["error"] is True
    assert result["metadata"]["trace"].startswith("Traceback (most recent call last):")
    assert result["metadata"]["trace"].endswith("ValueError: The shop is closed\n")


def test_expired_call_is_not_executed(service, redis_client):
    redis_client.rpush("my.shop:rpc_queue", call_message(kwargs={"a": 1, "b": 2}))
    redis_client.set("rpc_expiry_key:call-2", 1)
    redis_client.rpush("my.shop:rpc_queue", call_message(kwargs={"a": 3, "b": 4}, id="call-2"))
    service.start_worker(SERVER)
    wait_for(lambda: redis_client.exists("my.shop.add:result:call-2"))
    assert [r["a"] for r in service.records("add")] == [3]


# Calls


@pytest.mark.parametrize(
    "call,expected",
    [
        ("bus.my.shop.add(a=1, b=2)", 3),
        ("bus.my.shop.add.call(a=1, b=2, bus_options={'timeout': 4})", 3),
        ("asyncio.get_event_loop().run_until_complete(bus.my.shop.add.call_async(a=1, b=2))", 3),
        ("bus.my.shop.add_async(a=1, b=2)", 3),
        ("bus.client.config.api('my.shop').rpc_timeout", 5),
    ],
)
def test_call(service, wait_until_listening, call, expected):
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    assert service.run_client(CALL.format(call=call)) == expected


@pytest.mark.parametrize(
    "call,error,text",
    [
        (
            "bus.my.shop.fail()",
            "LightbusWorkerError",
            "Error while calling my.shop.fail: ValueError",
        ),
        ("bus.my.shop.add(1, 2)", "InvalidParameters", "using positional arguments"),
        ("bus.my.shop.add(a=1)", "ValidationError", "'b' is a required property"),
        ("bus.my.shop.add(a=1, b='x')", "ValidationError", "'x' is not of type 'integer'"),
        ("bus.my.shop.nothing()", "SchemaNotFound", "No schema found for 'nothing'"),
        ("bus.my.shop._private()", "InvalidName", "starts with an underscore"),
    ],
)
def test_call_fails(service, wait_until_listening, call, error, text):
    worker = service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    name, message = service.run_client(CALL.format(call=call))
    assert (name, text in message) == (error, True), message
    assert worker.is_running()


def test_error_includes_the_remote_stack_trace(service, wait_until_listening):
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    _, message = service.run_client(CALL.format(call="bus.my.shop.fail()"))
    assert "Remote stack trace:\nTraceback (most recent call last):" in message
    assert "ValueError: The shop is closed" in message


def test_arguments_and_results_are_converted(service, wait_until_listening):
    """The procedure gets its hinted types. The caller gets plain values."""
    module = """
        import datetime, decimal, typing
        class Order(typing.NamedTuple):
            price: decimal.Decimal
            when: typing.Optional[datetime.datetime]

        class OrderApi(lightbus.Api):
            class Meta:
                name = "my.orders"
            def double(self, order: Order) -> Order:
                record("double", order=repr(order))
                return order._replace(price=order.price * 2)

        bus = lightbus.create()
        bus.client.register_api(OrderApi())
        """
    service.start_worker(module)
    wait_until_listening(rpcs=1)
    result = service.run_client("""
        import decimal
        result = bus.my.orders.double(order={"price": decimal.Decimal("1.10"), "when": None})
        """)
    assert result == {"price": "2.20", "when": None}
    assert service.records("double")[0]["order"] == "Order(price=Decimal('1.10'), when=None)"


def test_procedures_run_in_threads(service, wait_until_listening):
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    service.run_client("bus.my.shop.add(a=1, b=2)")
    assert service.records("add")[0]["thread"].startswith("rpc_user_tpe")


@pytest.mark.questionable
def test_worker_executes_one_call_at_a_time(service, wait_until_listening):
    """A slow procedure holds up all other calls to the same worker"""
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    service.start_client("bus.my.shop.wait_for(name='slow')")
    service.wait_for_records("wait_for")
    result = service.run_client(
        CALL.format(call="bus.my.shop.add(a=1, b=2)"), config=with_timeouts(service, api=1)
    )
    assert result[0] == "LightbusTimeout"
    assert not service.records("add")
    service.release("slow")


def test_killed_worker_does_not_repeat_the_call(service, wait_until_listening):
    """Calls are delivered at most once"""
    worker = service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    client = service.start_client(
        CALL.format(call="bus.my.shop.wait_for(name='x')"), config=with_timeouts(service, api=2)
    )
    service.wait_for_records("wait_for")
    worker.kill()
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    assert client.result()[0] == "LightbusTimeout"
    assert service.run_client("result = bus.my.shop.add(a=1, b=2)") == 3
    assert len(service.records("wait_for")) == 1


@pytest.mark.questionable
@pytest.mark.parametrize("message", ['{"metadata": {}}', "nonsense", "invalid arguments"])
def test_bad_call_stops_the_worker(service, redis_client, wait_until_listening, message):
    if message == "invalid arguments":
        message = call_message(kwargs={"a": "x", "b": 1})
        redis_client.set("rpc_expiry_key:call-1", 1)
    worker = service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    redis_client.rpush("my.shop:rpc_queue", message)
    assert worker.wait() == 1


def test_calls_from_many_threads(service, wait_until_listening):
    """As in a web server: each thread gets a client of its own"""
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    result = service.run_client("""
        from concurrent.futures import ThreadPoolExecutor
        def call(i):
            bus.my.shop.order_placed.fire(order_id=i)
            return bus.my.shop.add(a=i, b=i)
        with ThreadPoolExecutor(5) as pool:
            result = list(pool.map(call, range(20)))
        """)
    assert result == [i * 2 for i in range(20)]


def test_worker_stands_still_while_a_call_arrives(service, wait_until_listening):
    """Redis has handed out the call to nobody else, so the worker must not drop it"""
    config = with_timeouts(service, api=30, transport=30)
    worker = service.start_worker(SERVER, config=config)
    wait_until_listening(rpcs=1)
    worker.signal(SIGSTOP)
    client = service.start_client("result = bus.my.shop.add(a=1, b=2)", config=config)
    # Longer than the worker waits for an answer of Redis
    time.sleep(11)
    worker.signal(SIGCONT)
    assert client.result() == 3


def test_caller_stands_still_while_the_result_arrives(service, wait_until_listening):
    config = with_timeouts(service, api=30, transport=30)
    service.start_worker(SERVER, config=config)
    wait_until_listening(rpcs=1)
    client = service.start_client(
        """
        async def main():
            call = asyncio.ensure_future(bus.my.shop.wait_for.call_async(name="call"))
            await asyncio.sleep(1)
            time.sleep(11)
            return await call

        result = asyncio.get_event_loop().run_until_complete(main())
        """,
        config=config,
    )
    service.wait_for_records("wait_for")
    time.sleep(2)
    service.release("call")
    assert client.result() == "call"


def test_timeouts_of_none_and_zero(service, redis_client, wait_until_listening):
    """The call is always sent. A plain one never waits for much longer than the configured time."""
    result = service.run_client(
        """
        started_at = time.monotonic()
        result = [attempt(bus.my.shop.add.call, a=1, b=2, bus_options={"timeout": None})]
        assert 1 < time.monotonic() - started_at < 4
        result.append(attempt(bus.my.shop.add.call, a=1, b=2, bus_options={"timeout": 0}))
        """,
        config=with_timeouts(service, api=1, transport=1),
    )
    assert result == ["TimeoutError", "LightbusTimeout"]
    assert redis_client.llen("my.shop:rpc_queue") == 2


def test_slow_hook_before_a_call(service, wait_until_listening):
    """The timeout is for the call, not for what comes before"""
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    result = service.run_client(
        """
        @bus.client.before_rpc_call()
        async def hook(rpc_message, client):
            await asyncio.sleep(1.2)

        call = bus.my.shop.add.call_async(a=1, b=2)
        result = asyncio.get_event_loop().run_until_complete(call)
        """,
        config=with_timeouts(service, api=1, transport=1),
    )
    assert result == 3


def test_client_in_a_forked_process(service, redis_client, wait_until_listening):
    """As in a pre-forking web server: each process creates its bus after the fork"""
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    service.run_client("""
        import os
        children = []
        for i in range(2):
            child = os.fork()
            if not child:
                bus = lightbus.create()
                record("child", total=bus.my.shop.add(a=i, b=1))
                os._exit(0)
            children.append(child)
        for child in children:
            assert os.waitpid(child, 0)[1] == 0
        """)
    assert sorted(r["total"] for r in service.records("child")) == [1, 2]


@pytest.mark.fixed_after_1_3_0a6
def test_connection_lost_after_the_call_was_sent(service, network, wait_until_listening):
    """The call is executed once, and the caller gets its result over a new connection"""
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    client = service.start_client("""
        bus.my.shop.add(a=1, b=1)
        record("ready")
        wait_until_released("call")
        result = bus.my.shop.add(a=1, b=2)
        """)
    service.wait_for_records("ready")
    network.lose_answer_to_next_call()
    time.sleep(0.2)
    service.release("call")
    assert client.result() == 3
    # A second attempt would come after a second
    time.sleep(1.5)
    assert [r["b"] for r in service.records("add")] == [1, 2]
    assert "Connection lost while calling my.shop.add" in client.output


@pytest.mark.fixed_after_1_3_0a6
@pytest.mark.parametrize("where", ["configuration", "call"])
def test_call_waits_for_a_busy_worker(service, wait_until_listening, where):
    """For as long as its own timeout, not only for the shorter one of the transport"""
    config = with_timeouts(service, api=10 if where == "configuration" else 1, transport=1)
    service.start_worker(SERVER, config=config)
    wait_until_listening(rpcs=1)
    service.start_client(
        "attempt(bus.my.shop.wait_for.call, name='busy', bus_options={'timeout': 10})"
    )
    service.wait_for_records("wait_for")
    options = "" if where == "configuration" else ", bus_options={'timeout': 10}"
    client = service.start_client(f"""
        record("calling")
        result = bus.my.shop.add.call(a=1, b=2{options})
        """)
    service.wait_for_records("calling")
    time.sleep(2)
    service.release("busy")
    assert client.result() == 3


@pytest.mark.fixed_after_1_3_0a6
def test_worker_tells_about_ignored_calls(service, wait_until_listening):
    worker = service.start_worker(SERVER, config=with_timeouts(service, api=3, transport=3))
    wait_until_listening(rpcs=1)
    service.start_client("attempt(bus.my.shop.wait_for, name='busy')")
    service.wait_for_records("wait_for")
    assert service.run_client(CALL.format(call="bus.my.shop.add(a=1, b=2)"))[0] == (
        "LightbusTimeout"
    )
    service.release("busy")
    wait_for(lambda: "Ignored a call of my.shop.add" in worker.output)
    assert not service.records("add")


@pytest.mark.fixed_after_1_3_0a6
@pytest.mark.parametrize(
    "procedure,error",
    [
        ("def f(self) -> int: return None", "Validation error"),
        ("def f(self): return object()", "TypeError"),
        ("def f(self) -> dict: return {date(2020, 1, 1): 5}", "TypeError"),
    ],
)
def test_result_which_cannot_be_sent(service, wait_until_listening, procedure, error):
    """The caller gets the error, and the worker goes on"""
    api = f"""
from datetime import date

class BadApi(lightbus.Api):
    class Meta:
        name = "my.bad"

    {procedure}

"""
    worker = service.start_worker(api + SERVER + "bus.client.register_api(BadApi())\n")
    wait_until_listening(rpcs=1)
    [name, text] = service.run_client(CALL.format(call="bus.my.bad.f()"))
    assert name == "LightbusWorkerError"
    assert error in text
    assert service.run_client("result = bus.my.shop.add(a=1, b=2)") == 3
    assert worker.is_running()
