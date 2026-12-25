"""Firing events, and handling them in a worker"""

import time

import pytest

from harness import wait_for

STREAM = b"my.shop.*:stream"
METADATA = {"id": "1", "api_name": "my.shop", "event_name": "order_placed", "version": "1"}

LISTENER = """
bus = lightbus.create()
bus.client.register_api(ShopApi())

@bus.client.on_start()
def on_start(**kwargs):
    bus.my.shop.order_placed.listen(handle, listener_name="handle")

def handle(event, order_id):
    record("handled", order_id=order_id)
"""

# Says when it starts, then waits for the test to release it
SLOW_LISTENER = """
bus = lightbus.create()
bus.client.register_api(ShopApi())

@bus.client.on_start()
def on_start(**kwargs):
    bus.my.shop.order_placed.listen(handle, listener_name="handle")

def handle(event, order_id):
    record("started", order_id=order_id)
    wait_until_released(str(order_id))
    record("handled", order_id=order_id)
"""


def fire(*order_ids):
    return f"for i in {order_ids}: bus.my.shop.order_placed.fire(order_id=i)"


def pending(redis_client, group="shop-handle"):
    return redis_client.xpending(STREAM, group)["pending"]


def order_ids(records):
    return [r["order_id"] for r in records]


# Stored form


def test_stored_event(service, redis_client):
    result = service.run_client("""
        message = bus.my.shop.order_placed.fire(order_id=1, note="café")
        result = [message.id, message.native_id, type(message).__name__, message.kwargs]
        """)
    [[native_id, fields]] = redis_client.xrange(STREAM)
    assert list(fields.items()) == [
        (b"id", result[0].encode()),
        (b"api_name", b"my.shop"),
        (b"event_name", b"order_placed"),
        (b"version", b"1"),
        (b":order_id", b"1"),
        (b":note", b'"caf\\u00e9"'),
    ]
    assert result[1:] == [
        native_id.decode(),
        "EventMessage",
        {"order_id": 1, "note": "café"},
    ]


def test_stored_values(service, redis_client):
    """The encoding of each type of value, which other versions must be able to read"""
    service.run_client("""
        import collections, dataclasses, datetime, decimal, enum, typing, uuid
        class Colour(enum.Enum):
            RED = "red"
        class Point(typing.NamedTuple):
            x: int
            y: typing.Optional[Colour]
        @dataclasses.dataclass
        class Data:
            when: datetime.datetime
            point: Point
        class Custom:
            def __to_bus__(self):
                return {"custom": Colour.RED}
        values = [
            None, True, 1.5, "text", b"\\x00\\xff", Colour.RED, Point(1, Colour.RED),
            Data(datetime.datetime(2020, 1, 2, 3, 4, 5, 6, datetime.timezone.utc), Point(1, None)),
            datetime.date(2020, 1, 2), decimal.Decimal("1.10"), complex(1, 2),
            uuid.UUID(int=1), {1}, (1, "a"), {"b": 1, "a": {2: 3}}, Custom(),
            collections.OrderedDict(b=1),
        ]
        bus.my.shop.order_shipped.fire(order_id=values)
        """)
    [[_, fields]] = redis_client.xrange(STREAM)
    assert fields[b":order_id"] == (
        b'[null, true, 1.5, "text", "AP8=", "red", {"x": 1, "y": "red"}, '
        b'{"point": {"x": 1, "y": null}, "when": "2020-01-02T03:04:05.000006+00:00"}, '
        b'"2020-01-02", "1.10", "(1+2j)", "00000000-0000-0000-0000-000000000001", [1], [1, "a"], '
        b'{"a": {"2": 3}, "b": 1}, {"custom": "red"}, {"b": 1}]'
    )


def test_one_stream_per_event(service, redis_client, wait_until_listening):
    service.start_worker(LISTENER, config=service.config(stream_use="per_event"))
    wait_until_listening(events=1)
    service.run_client(fire(1))
    service.wait_for_records("handled")
    assert redis_client.keys("*stream*") == [b"my.shop.order_placed:stream"]


@pytest.mark.parametrize("limit,expected", [(100, range(100, 201)), (None, [250])])
def test_stream_length(service, redis_client, limit, expected):
    """Streams are trimmed to roughly the maximum length, which is 100,000 by default"""
    service.run_client(
        "for i in range(250): bus.my.shop.order_placed.fire(order_id=i)",
        config=service.config(max_stream_length=limit),
    )
    assert redis_client.xlen(STREAM) in expected


# Consumer groups


def test_consumer_group(service, redis_client, wait_until_listening):
    """The group is named after service and listener, and the consumer after the process"""
    service.start_worker(LISTENER, process_name="worker_a")
    wait_until_listening(events=1)
    [[_, fields]] = redis_client.xrange(STREAM)
    assert fields == {b"": b""}, "An empty message creates the stream"
    [group] = redis_client.xinfo_groups(STREAM)
    assert (group["name"], group["pending"]) == (b"shop-handle", 0)
    [consumer] = redis_client.xinfo_consumers(STREAM, "shop-handle")
    assert consumer["name"] == b"worker_a"


def test_new_listener_gets_new_events_only(service, wait_until_listening):
    service.run_client(fire(1))
    service.start_worker(LISTENER)
    wait_until_listening(events=1)
    service.run_client(fire(2))
    assert order_ids(service.wait_for_records("handled")) == [2]


def test_events_wait_while_worker_is_stopped(service, redis_client, wait_until_listening):
    worker = service.start_worker(LISTENER)
    wait_until_listening(events=1)
    worker.stop()
    service.run_client(fire(1, 2))
    service.start_worker(LISTENER, process_name="worker_2")
    assert order_ids(service.wait_for_records("handled", 2)) == [1, 2]
    wait_for(lambda: pending(redis_client) == 0)


@pytest.mark.parametrize(
    "since,expected",
    [
        ("'0'", [1, 2, 3]),
        ("second.native_id", [3]),
        ("['0']", [1, 2, 3]),
        # Dates are inclusive only to the millisecond, and event 2 is later than its date
        ("datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc)", [3]),
    ],
)
def test_since(service, redis_client, wait_until_listening, since, expected):
    """`since` decides where a new listener starts"""
    service.run_client(fire(1))
    service.run_client(fire(2))
    second = redis_client.xrevrange(STREAM, count=1)[0][0].decode()
    service.run_client(fire(3))
    service.start_worker(f"""
        import datetime
        class second: native_id = "{second}"
        ms = int(second.native_id.split("-")[0])
        bus = lightbus.create()

        @bus.client.on_start()
        def on_start(**kwargs):
            bus.my.shop.order_placed.listen(
                handle, listener_name="handle", bus_options=dict(since={since})
            )

        def handle(event, order_id):
            record("handled", order_id=order_id)
        """)
    wait_until_listening(events=1)
    service.run_client(fire(4))
    assert order_ids(service.wait_for_records("handled", len(expected) + 1)) == [*expected, 4]


def test_unused_consumers_and_groups_are_removed(service, redis_client, wait_until_listening):
    """A worker removes consumers idle for `consumer_ttl`, and groups with none left

    It only does so once it has been connected for a while, here for `consumer_ttl`.
    """
    redis_client.xgroup_create(STREAM, "no_consumers", mkstream=True)
    redis_client.xgroup_create(STREAM, "idle")
    redis_client.xgroup_create(STREAM, "mixed")
    redis_client.xadd(STREAM, {"": ""})
    for group in ("idle", "mixed"):
        redis_client.xreadgroup(group, "old", {STREAM: ">"})
    wait_for(lambda: redis_client.xinfo_consumers(STREAM, "mixed")[0]["idle"] > 2100)
    service.start_worker(LISTENER, config=service.config(consumer_ttl=2))
    wait_until_listening(events=1)

    def groups():
        return {g["name"] for g in redis_client.xinfo_groups(STREAM)}

    def are_cleaned_up():
        redis_client.xreadgroup("mixed", "recent", {STREAM: "0"})
        return groups() == {b"mixed", b"shop-handle"}

    assert groups() == {b"no_consumers", b"idle", b"mixed", b"shop-handle"}
    wait_for(are_cleaned_up)
    assert [c["name"] for c in redis_client.xinfo_consumers(STREAM, "mixed")] == [b"recent"]


# Delivery


def test_event_is_acknowledged_after_handling(service, redis_client, wait_until_listening):
    service.start_worker(SLOW_LISTENER)
    wait_until_listening(events=1)
    service.run_client(fire(1))
    service.wait_for_records("started")
    assert pending(redis_client) == 1
    service.release("1")
    wait_for(lambda: pending(redis_client) == 0)


def test_order_and_exactly_one_delivery(service, redis_client, wait_until_listening):
    service.start_worker(LISTENER)
    wait_until_listening(events=1)
    service.run_client(fire(*range(100)))
    assert order_ids(service.wait_for_records("handled", 100)) == list(range(100))
    wait_for(lambda: pending(redis_client) == 0)
    assert len(service.records("handled")) == 100


def test_workers_of_a_service_share_events(service, redis_client, wait_until_listening):
    service.start_worker(LISTENER, process_name="worker_1")
    service.start_worker(LISTENER, process_name="worker_2")
    wait_until_listening(events=2)
    service.run_client(fire(*range(100)))
    service.wait_for_records("handled", 100)
    wait_for(lambda: pending(redis_client) == 0)
    assert sorted(order_ids(service.records("handled"))) == list(range(100))


def test_each_listener_gets_every_event(service, wait_until_listening):
    service.start_worker("""
        bus = lightbus.create()

        @bus.client.on_start()
        def on_start(**kwargs):
            for name in "ab":
                bus.my.shop.order_placed.listen(make_handler(name), listener_name=name)

        def make_handler(name):
            return lambda event, order_id: record(name, order_id=order_id)
        """)
    wait_until_listening(events=2)
    service.run_client(fire(1, 2))
    assert order_ids(service.wait_for_records("a", 2)) == [1, 2]
    assert order_ids(service.wait_for_records("b", 2)) == [1, 2]


def test_listeners_run_side_by_side(service, wait_until_listening):
    """A listener handles one event at a time, without holding up other listeners"""
    service.start_worker("""
        bus = lightbus.create()

        @bus.client.on_start()
        def on_start(**kwargs):
            bus.my.shop.order_placed.listen(slow, listener_name="slow")
            bus.my.shop.order_placed.listen(quick, listener_name="quick")

        def slow(event, order_id):
            record("slow", order_id=order_id)
            wait_until_released("slow")

        async def quick(event, order_id):
            record("quick", order_id=order_id)
        """)
    wait_until_listening(events=2)
    service.run_client(fire(1, 2))
    service.wait_for_records("quick", 2)
    assert order_ids(service.wait_for_records("slow")) == [1]
    service.release("slow")
    assert order_ids(service.wait_for_records("slow", 2)) == [1, 2]


def test_unwanted_events_are_acknowledged(service, redis_client, wait_until_listening):
    service.start_worker(LISTENER)
    wait_until_listening(events=1)
    service.run_client("bus.my.shop.order_shipped.fire(order_id=1)\n" + fire(2))
    assert order_ids(service.wait_for_records("handled")) == [2]
    wait_for(lambda: pending(redis_client) == 0)


@pytest.mark.parametrize(
    "events",
    ['[("my.shop", "*")]', '[("my.shop", "order_placed"), ("my.shop", "order_shipped")]'],
)
def test_listen_for_several_events(service, wait_until_listening, events):
    service.start_worker(f"""
        bus = lightbus.create()

        @bus.client.on_start()
        async def on_start(client):
            client.listen_for_events({events}, handle, listener_name="all")

        def handle(event_message, **kwargs):
            record("handled", event=event_message.canonical_name, kwargs=kwargs)
        """)
    wait_until_listening(events=1)
    service.run_client(fire(1) + "\nbus.my.shop.order_shipped.fire(order_id='2')")
    handled = service.wait_for_records("handled", 2)
    assert [(r["event"], r["kwargs"]) for r in handled] == [
        ("my.shop.order_placed", {"order_id": 1}),
        ("my.shop.order_shipped", {"order_id": "2"}),
    ]


@pytest.mark.fixed_after_1_3_0a6
def test_listen_for_events_of_several_apis(service, wait_until_listening):
    """An event which has the same name in both APIs is only handled for the API which was asked for"""
    service.start_worker("""
        bus = lightbus.create()

        @bus.client.on_start()
        async def on_start(client):
            events = [("my.shop", "order_placed"), ("my.other", "thing")]
            client.listen_for_events(events, handle, listener_name="all")

        def handle(event_message, **kwargs):
            record("handled", event=event_message.canonical_name)
        """)
    wait_until_listening(events=1)
    service.run_client("""
        class OtherApi(lightbus.Api):
            order_placed = lightbus.Event()
            thing = lightbus.Event()

            class Meta:
                name = "my.other"

        bus.client.register_api(OtherApi())
        bus.my.other.order_placed.fire()
        bus.my.other.thing.fire()
        bus.my.shop.order_placed.fire(order_id=1)
        """)
    handled = service.wait_for_records("handled", 2)
    assert sorted(r["event"] for r in handled) == ["my.other.thing", "my.shop.order_placed"]


@pytest.mark.fixed_after_1_3_0a6
def test_wildcard_with_one_stream_per_event(service, wait_until_listening):
    """This never worked, but at least it is in the log"""
    worker = service.start_worker(
        """
        bus = lightbus.create()

        @bus.client.on_start()
        async def on_start(client):
            client.listen_for_events([("my.shop", "*")], handle, listener_name="all")

        def handle(event_message, **kwargs):
            pass
        """,
        config=service.config(stream_use="per_event"),
    )
    wait_until_listening(events=1)
    assert "It will receive nothing" in worker.output


def test_what_a_handler_receives(service, redis_client, wait_until_listening):
    """Handlers get the message, then arguments converted to their type hints"""
    service.start_worker("""
        import datetime, decimal, typing
        bus = lightbus.create()

        @bus.client.on_start()
        def on_start(**kwargs):
            bus.my.shop.order_shipped.listen(in_thread, listener_name="in_thread")
            bus.my.shop.order_shipped.listen(in_loop, listener_name="in_loop")

        class Order(typing.NamedTuple):
            price: decimal.Decimal
            when: typing.Optional[datetime.datetime]

        def in_thread(event, order_id: Order):
            record("in_thread", value=repr(order_id), type=type(event).__name__,
                   metadata=event.get_metadata(), kwargs=event.kwargs, date=str(event.datetime))

        async def in_loop(event, order_id):
            record("in_loop", value=repr(order_id))
        """)
    wait_until_listening(events=2)
    message_id = service.run_client("""
        value = {"price": "1.10", "when": "2020-01-02T03:04:05"}
        result = bus.my.shop.order_shipped.fire(order_id=value).id
        """)
    [in_thread] = service.wait_for_records("in_thread")
    [in_loop] = service.wait_for_records("in_loop")
    native_id = redis_client.xrevrange(STREAM, count=1)[0][0].decode()
    assert in_thread["value"] == (
        "Order(price=Decimal('1.10'), when=datetime.datetime(2020, 1, 2, 3, 4, 5))"
    )
    assert in_thread["kwargs"] == {"order_id": {"price": "1.10", "when": "2020-01-02T03:04:05"}}
    assert in_thread["type"] == "RedisEventMessage"
    assert in_thread["metadata"] == {
        "id": message_id,
        "api_name": "my.shop",
        "event_name": "order_shipped",
        "version": 1,
        "stream": STREAM.decode(),
        "native_id": native_id,
        "consumer_group": "shop-in_thread",
    }
    assert in_thread["date"].endswith("+00:00")
    assert in_thread["thread"].startswith("listener_user_tpe")
    assert in_loop["value"] == "{'price': '1.10', 'when': '2020-01-02T03:04:05'}"
    assert in_loop["thread"] == "MainThread"


def test_handlers_can_use_the_bus(service, wait_until_listening):
    """Handlers in threads and in the event loop may fire events and call RPCs"""
    service.start_worker("""
        bus = lightbus.create()
        bus.client.register_api(ShopApi())

        @bus.client.on_start()
        def on_start(**kwargs):
            bus.my.shop.order_placed.listen(in_thread, listener_name="in_thread")
            bus.my.shop.order_placed.listen(in_loop, listener_name="in_loop")
            bus.my.shop.order_shipped.listen(shipped, listener_name="shipped")

        def in_thread(event, order_id):
            total = bus.my.shop.add(a=order_id, b=1)
            bus.my.shop.order_shipped.fire(order_id=total)

        async def in_loop(event, order_id):
            total = await bus.my.shop.add.call_async(a=order_id, b=10)
            await bus.my.shop.order_shipped.fire_async(order_id=total)

        def shipped(event, order_id):
            record("shipped", order_id=order_id)
        """)
    wait_until_listening(events=3, rpcs=1)
    service.run_client(fire(1))
    assert sorted(order_ids(service.wait_for_records("shipped", 2))) == [2, 11]


# Failure


def test_error_in_handler_stops_the_worker(service, redis_client, wait_until_listening):
    """The event stays pending, and is handled again when the same process name comes back"""
    bus_module = """
        bus = lightbus.create()

        @bus.client.on_start()
        def on_start(**kwargs):
            bus.my.shop.order_placed.listen(handle, listener_name="handle")

        def handle(event, order_id):
            record("handled", order_id=order_id)
            if not is_released("repaired"):
                raise ValueError("Something is wrong")
        """
    worker = service.start_worker(bus_module)
    wait_until_listening(events=1)
    service.run_client(fire(1, 2))
    assert worker.wait() == 1
    assert "ValueError: Something is wrong" in worker.output
    assert "on_error=lightbus.OnError.ACKNOWLEDGE_AND_LOG" in worker.output
    assert order_ids(service.records("handled")) == [1]
    assert pending(redis_client) >= 1
    service.release("repaired")
    service.start_worker(bus_module)
    assert order_ids(service.wait_for_records("handled", 3)) == [1, 1, 2]
    wait_for(lambda: pending(redis_client) == 0)


LISTENER_WHICH_LOGS_ERRORS = """
bus = lightbus.create()

@bus.client.on_start()
def on_start(**kwargs):
    {listen}

{define} handle(event, order_id):
    record("handled", order_id=order_id)
    if order_id == 1:
        raise ValueError("Something is wrong")
"""
LISTEN_FOR_EVENTS = """bus.client.listen_for_events(
        [("my.shop", "order_placed")], handle, listener_name="handle",
        on_error=lightbus.OnError.ACKNOWLEDGE_AND_LOG)"""
LISTEN = """bus.my.shop.order_placed.listen(
        handle, listener_name="handle", on_error=lightbus.OnError.ACKNOWLEDGE_AND_LOG)"""


def test_acknowledge_and_log(service, redis_client, wait_until_listening):
    worker = service.start_worker(
        LISTENER_WHICH_LOGS_ERRORS.format(listen=LISTEN_FOR_EVENTS, define="async def")
    )
    wait_until_listening(events=1)
    service.run_client(fire(1, 2))
    assert order_ids(service.wait_for_records("handled", 2)) == [1, 2]
    wait_for(lambda: pending(redis_client) == 0)
    assert worker.is_running()
    assert "ValueError: Something is wrong" in worker.output


@pytest.mark.fixed_after_1_3_0a6
def test_acknowledge_and_log_with_plain_function(service, redis_client, wait_until_listening):
    """It runs in a thread, as with other values of on_error, and logs no error without need"""
    worker = service.start_worker(
        LISTENER_WHICH_LOGS_ERRORS.format(listen=LISTEN_FOR_EVENTS, define="def")
    )
    wait_until_listening(events=1)
    service.run_client(fire(2))
    [handled] = service.wait_for_records("handled")
    wait_for(lambda: pending(redis_client) == 0)
    assert handled["thread"] != "MainThread"
    assert "Error" not in worker.output

    service.run_client(fire(1, 3))
    assert order_ids(service.wait_for_records("handled", 3)) == [2, 1, 3]
    wait_for(lambda: pending(redis_client) == 0)
    assert "ValueError: Something is wrong" in worker.output


@pytest.mark.fixed_after_1_3_0a6
def test_on_error_of_listen(service, wait_until_listening):
    """listen() respects on_error, as listen_for_events() does"""
    worker = service.start_worker(
        LISTENER_WHICH_LOGS_ERRORS.format(listen=LISTEN, define="async def")
    )
    wait_until_listening(events=1)
    service.run_client(fire(1, 2))
    assert order_ids(service.wait_for_records("handled", 2)) == [1, 2]
    assert worker.is_running()


def test_killed_worker_gets_its_events_back_after_restart(
    service, redis_client, wait_until_listening
):
    worker = service.start_worker(SLOW_LISTENER)
    wait_until_listening(events=1)
    service.run_client(fire(1))
    service.wait_for_records("started")
    worker.kill()
    service.release("1")
    service.start_worker(SLOW_LISTENER)
    service.wait_for_records("handled")
    wait_for(lambda: pending(redis_client) == 0)
    assert order_ids(service.records("started")) == [1, 1]


def test_other_worker_takes_over_from_killed_worker(service, redis_client, wait_until_listening):
    """Events are taken over once they are older than `acknowledgement_timeout`"""
    config = service.config(acknowledgement_timeout=1, reclaim_interval=0.2)
    worker = service.start_worker(SLOW_LISTENER, config=config)
    wait_until_listening(events=1)
    service.run_client(fire(1, 2))
    [first] = service.wait_for_records("started")
    worker.kill()
    service.release("1")
    service.release("2")
    service.start_worker(SLOW_LISTENER, process_name="worker_2")
    handled = {r["order_id"]: r for r in service.wait_for_records("handled", 2)}
    assert set(handled) == {1, 2}
    assert handled[1]["time"] - first["time"] > 0.9
    wait_for(lambda: pending(redis_client) == 0)


@pytest.mark.fixed_after_1_3_0a6
def test_slow_event(service, redis_client, wait_until_listening):
    """A worker does not take back its own event if handling takes over `acknowledgement_timeout`"""
    config = service.config(acknowledgement_timeout=0.3, reclaim_interval=0.1)
    service.start_worker(SLOW_LISTENER, config=config)
    wait_until_listening(events=1)
    service.run_client(fire(1, 2))
    first = service.wait_for_records("started")[0]
    wait_for(lambda: time.time() - first["time"] > 1)
    service.release("1")
    service.release("2")
    service.wait_for_records("handled", 2)
    wait_for(lambda: pending(redis_client) == 0)
    assert order_ids(service.records("handled")) == [1, 2]


FAILING_LISTENER = """
bus = lightbus.create()

@bus.client.on_start()
def on_start(**kwargs):
    bus.my.shop.order_placed.listen(handle, listener_name="handle")

def handle(event, order_id):
    record("started", order_id=order_id)
    if order_id == 1:
        raise ValueError("Always fails")
    record("handled", order_id=order_id)
"""


@pytest.mark.questionable
def test_event_which_always_fails(service, redis_client, wait_until_listening):
    """It is the first one after each restart, so the listener never gets to later events"""
    worker = service.start_worker(FAILING_LISTENER)
    wait_until_listening(events=1)
    service.run_client(fire(1, 2))
    assert worker.wait() == 1
    for _ in range(2):
        assert service.start_worker(FAILING_LISTENER).wait() == 1
    assert order_ids(service.records("started")) == [1, 1, 1]


@pytest.mark.fixed_after_1_3_0a6
def test_group_of_quiet_worker_is_kept(service, redis_client, wait_until_listening):
    """A new worker does not remove a living one, for which there was no event for a long time"""
    config = service.config(consumer_ttl=2, reclaim_interval=0.5)
    quiet = service.start_worker(LISTENER, config=config)
    wait_until_listening(events=1)
    time.sleep(3)
    service.start_worker(
        LISTENER.replace("handled", "handled by new one"),
        module="new",
        env={"LIGHTBUS_SERVICE_NAME": "new"},
    )
    wait_until_listening(events=2)
    service.run_client(fire(1))
    service.wait_for_records("handled by new one")
    assert order_ids(service.wait_for_records("handled")) == [1]
    assert quiet.is_running()


@pytest.mark.fixed_after_1_3_0a6
def test_first_start_of_many_listeners(service, wait_until_listening):
    """No listener removes the new consumer group of another"""
    worker = service.start_worker("""
        def make_api(number):
            class Api(lightbus.Api):
                happened = lightbus.Event()
                class Meta:
                    name = f"api.n{number}"
            return Api

        bus = lightbus.create()
        apis = [make_api(number) for number in range(6)]

        @bus.client.on_start()
        def on_start(**kwargs):
            for number in range(10):
                bus.client.listen_for_events(
                    [(api.Meta.name, "happened") for api in apis],
                    lambda event: None,
                    listener_name=f"listener_{number}",
                )
        """)
    wait_until_listening(events=10)
    assert worker.stop() == 0


def kill_worker_and_delete_its_event(service, redis_client, wait_until_listening):
    worker = service.start_worker(SLOW_LISTENER)
    wait_until_listening(events=1)
    service.run_client(fire(1))
    service.wait_for_records("started")
    worker.kill()
    redis_client.xtrim(STREAM, 0, approximate=False)


def test_deleted_event_of_killed_worker(service, redis_client, wait_until_listening):
    """Another worker forgets an event which was trimmed from the stream"""
    kill_worker_and_delete_its_event(service, redis_client, wait_until_listening)
    worker = service.start_worker(
        SLOW_LISTENER,
        process_name="worker_2",
        config=service.config(acknowledgement_timeout=0.3, reclaim_interval=0.1),
    )
    wait_for(lambda: pending(redis_client) == 0)
    service.release("2")
    service.run_client(fire(2))
    assert order_ids(service.wait_for_records("handled")) == [2]
    assert worker.is_running()


@pytest.mark.fixed_after_1_3_0a6
def test_deleted_event_of_restarted_worker(service, redis_client, wait_until_listening):
    """The same worker starts again, and forgets an event which was trimmed from the stream"""
    kill_worker_and_delete_its_event(service, redis_client, wait_until_listening)
    service.release("2")
    worker = service.start_worker(SLOW_LISTENER)
    wait_for(lambda: pending(redis_client) == 0)
    service.run_client(fire(2))
    assert order_ids(service.wait_for_records("handled")) == [2]
    assert worker.is_running()


@pytest.mark.questionable
@pytest.mark.parametrize(
    "fields,error",
    [
        ({"nonsense": "1"}, "InvalidMessage: Required key 'id' missing"),
        ({**METADATA, ":order_id": "{"}, "JSONDecodeError"),
        ({**METADATA, ":order_id": '"x"'}, "ValidationError"),
    ],
)
def test_bad_message_stops_every_worker(service, redis_client, wait_until_listening, fields, error):
    """The message stays pending, so the worker stops again after each restart"""
    worker = service.start_worker(LISTENER)
    wait_until_listening(events=1)
    redis_client.xadd(STREAM, fields)
    assert worker.wait() == 1
    assert error in worker.output
    assert service.start_worker(LISTENER).wait() == 1
    assert pending(redis_client) == 1


# Refused by the client


@pytest.mark.parametrize(
    "code,error",
    [
        ("bus.my.shop.order_placed.fire()", "InvalidEventArguments"),
        ("bus.my.shop.order_placed.fire(order_id=1, x=1)", "InvalidEventArguments"),
        ("bus.my.shop.order_placed.fire(1)", "InvalidParameters"),
        ("bus.my.shop.order_placed.fire(order_id='x')", "ValidationError"),
        ("bus.my.shop.order_lost.fire()", "EventNotFound"),
        ("bus.my.shop._order.fire()", "InvalidName"),
        ("bus.other.thing.fire()", "UnknownApi"),
        ("bus.my.shop.order_shipped.fire(order_id=type('X', (), {})())", "DeformError"),
    ],
)
def test_event_is_refused(service, redis_client, code, error):
    result = service.run_client(f"""
        try:
            {code}
        except Exception as e:
            result = [type(e).__name__, type(e).__module__]
        """)
    assert result == [error, "lightbus.exceptions"]
    assert not redis_client.exists(STREAM)


@pytest.mark.parametrize(
    "options",
    [
        {"batch_size": 0},
        {"batch_size": -1},
        {"reclaim_batch_size": -1},
        {"acknowledgement_timeout": float("inf")},
    ],
    ids=str,
)
def test_options_without_a_limit(service, wait_until_listening, options):
    service.start_worker(LISTENER, config=service.config(**options))
    wait_until_listening(events=1)
    service.run_client(fire(1))
    assert order_ids(service.wait_for_records("handled")) == [1]
