"""Several buses, and the tools for tests of services"""

import pytest


@pytest.mark.questionable
def test_two_buses_in_one_thread(service):
    """The last bus created is used for both"""
    result = service.run_client("""
        other = lightbus.create(service_name="other")
        result = [bus.client.config.service_name, other.client.config.service_name]
        """)
    assert result == ["other", "other"]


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
