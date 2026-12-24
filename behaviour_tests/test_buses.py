"""Several buses, and the tools for tests of services"""

import pytest


@pytest.mark.fixed_after_1_3_0a6
def test_two_buses_in_one_thread(service, redis_client):
    """Each has its own configuration, APIs and hooks"""
    result = service.run_client("""
        other = lightbus.create(service_name="other")
        other.client.register_api(OtherApi())

        @bus.client.before_event_sent()
        async def hook(event_message, client):
            record("hook", service_name=client.config.service_name)

        bus.my.shop.order_placed.fire(order_id=1)
        result = [
            bus.client.config.service_name != "other",
            other.client.config.service_name,
            attempt(other.my.shop.order_placed.fire, order_id=2),
        ]
        """)
    assert result == [True, "other", "UnknownApi"]
    [hook] = service.records("hook")
    assert hook["service_name"] != "other"
    assert redis_client.xlen("my.shop.*:stream") == 1


def test_bus_mocker(service, redis_client):
    """The mock is passed to the decorated function. Nothing is sent, but the schema is loaded."""
    result = service.run_client("""
        from lightbus.utilities.testing import bus_mocker

        @bus_mocker(bus)
        def run_test(bus_mock):
            bus_mock.mockRpcCall("my.shop.add", result=5)
            bus_mock.mockEventFiring("my.shop.order_placed")
            result["call"] = bus.my.shop.add(a=1, b=2)
            result["fire"] = attempt(bus.my.shop.order_placed.fire, order_id=1)
            bus_mock.assertEventFired("my.shop.order_placed", times=1)
            bus_mock.assertEventNotFired("my.shop.order_shipped")
            bus_mock.assertRpcCalled("my.shop.add", times=1)
            bus_mock.assertRpcNotCalled("my.shop.fail")
            [message] = bus_mock.getEventMessages("my.shop.order_placed")
            result["event"] = message.kwargs
            [message] = bus_mock.getRpcMessages()
            result["rpc"] = message.kwargs
            result["not mocked"] = attempt(bus.my.shop.order_shipped.fire, order_id=1)
            result["not valid"] = attempt(bus.my.shop.order_placed.fire, order_id="x")

        result = {}
        run_test()
        """)
    assert result == {
        "call": 5,
        "fire": "ok",
        "event": {"order_id": 1},
        "rpc": {"a": 1, "b": 2},
        "not mocked": "AssertionError",
        "not valid": "ValidationError",
    }
    assert not redis_client.exists("my.shop.*:stream", "my.shop:rpc_queue")


@pytest.mark.fixed_after_1_3_0a6
def test_bus_mocker_many_times(service):
    """As in a large collection of tests"""
    count = service.run_client("""
        from lightbus.utilities.testing import bus_mocker
        for i in range(400):
            with bus_mocker(bus) as mock:
                mock.mock_event_firing("my.shop.order_placed")
                bus.my.shop.order_placed.fire(order_id=i)
                mock.assert_events_fired("my.shop.order_placed", times=1)
        result = i + 1
        """)
    assert count == 400


@pytest.mark.fixed_after_1_3_0a6
def test_bus_mocker_within_another(service, redis_client):
    """The outer one sees everything, and still works after the inner one"""
    result = service.run_client("""
        from lightbus.utilities.testing import bus_mocker
        with bus_mocker(bus, require_mocking=False) as outer:
            bus.my.shop.order_placed.fire(order_id=1)
            with bus_mocker(bus, require_mocking=False) as inner:
                bus.my.shop.order_placed.fire(order_id=2)
            bus.my.shop.order_placed.fire(order_id=3)
        result = [
            [message.kwargs["order_id"] for message in mock.get_event_messages()]
            for mock in (outer, inner)
        ]
        """)
    assert result == [[1, 2, 3], [2]]
    assert not redis_client.exists("my.shop.*:stream")
