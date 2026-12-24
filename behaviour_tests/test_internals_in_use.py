"""Undocumented parts which services are known to use, so they must keep working"""


def test_task_added_while_running(service):
    """A task can be added to a running worker. An error in it stops the worker."""
    worker = service.start_worker("""
        import datetime
        from lightbus.client.utilities import queue_exception_checker
        from lightbus.utilities.async_tools import call_every

        bus = lightbus.create()

        @bus.client.on_start()
        async def on_start(client):
            task = call_every(
                callback=heartbeat,
                timedelta=datetime.timedelta(milliseconds=50),
                also_run_immediately=False,
            )
            task = asyncio.ensure_future(queue_exception_checker(task, bus.client.error_queue))
            bus.client._background_tasks.append(task)

        def heartbeat():
            record("heartbeat")
            if is_released("broken"):
                raise ValueError("Something is wrong")
        """)
    service.wait_for_records("heartbeat", 3)
    service.release("broken")
    assert worker.wait() == 1
    assert "ValueError: Something is wrong" in worker.output


def test_api_can_be_removed(service):
    result = service.run_client("""
        registry = bus.client.event_client.api_registry
        registry.remove("my.shop")
        result = [registry.names(), attempt(bus.my.shop.order_placed.fire, order_id=1)]
        """)
    assert result == [["internal.state", "internal.metrics"], "UnknownApi"]


def test_stream_ids(service):
    """The sequence number becomes microseconds in a date"""
    result = service.run_client("""
        import datetime
        from lightbus.transports.redis.utilities import (
            datetime_to_redis_steam_id, redis_steam_id_to_datetime, redis_stream_id_add_one,
            redis_stream_id_subtract_one,
        )
        date = datetime.datetime(2020, 1, 2, 3, 4, 5, 678000, datetime.timezone.utc)
        id = datetime_to_redis_steam_id(date)
        result = [id, str(redis_steam_id_to_datetime("1577934245678-3")),
                  redis_stream_id_add_one(id), redis_stream_id_subtract_one(id)]
        """)
    assert result == [
        "1577934245678-0",
        "2020-01-02 03:04:05.678003+00:00",
        "1577934245678-1",
        "1577934245677-18446744073709551615",
    ]


def test_conversion_functions(service):
    result = service.run_client("""
        import datetime, typing
        from lightbus.utilities.casting import cast_to_hint, cast_to_signature
        from lightbus.utilities.deforming import deform_to_bus

        class Point(typing.NamedTuple):
            x: int
            when: typing.Optional[datetime.date] = None

        def function(point: Point, other, count: int = 1): pass

        result = [
            repr(cast_to_hint({"x": "1"}, Point)),
            repr(cast_to_hint([{"x": 1}], typing.List[Point])),
            repr(cast_to_hint("x", int)),
            repr(cast_to_signature({"point": {"x": 1, "when": "2020-01-02"}, "other": "1"}, function)),
            deform_to_bus({"point": Point(1, datetime.date(2020, 1, 2))}),
        ]
        """)
    assert result == [
        "Point(x=1, when=None)",
        "[Point(x=1, when=None)]",
        "'x'",
        "{'point': Point(x=1, when=datetime.date(2020, 1, 2)), 'other': '1'}",
        {"point": {"x": 1, "when": "2020-01-02"}},
    ]


def test_block(service):
    """Runs a coroutine from plain code"""
    result = service.run_client("""
        from lightbus.utilities.async_tools import block

        async def coroutine():
            await asyncio.sleep(0)
            return 5

        result = [block(coroutine()), block(bus.my.shop.order_placed.fire_async(order_id=1)).api_name]
        """)
    assert result == [5, "my.shop"]
