import asyncio

import pytest

from lightbus.api import Api, Event
from lightbus.path import BusPath
from lightbus.message import RpcMessage, EventMessage
from lightbus.plugins.metrics import MetricsPlugin
from tests.conftest import Worker

pytestmark = pytest.mark.unit


class TestApi(Api):
    my_event = Event(parameters=["f"])

    class Meta:
        name = "my_company.auth"

    def check_password(self, username, password):
        return True


@pytest.mark.asyncio
async def test_rpc_call(dummy_bus: BusPath, worker: Worker, sent):
    # Setup the bus and do the call
    dummy_bus.client.plugin_registry.set_plugins(
        plugins=[MetricsPlugin(service_name="foo", process_name="bar")]
    )
    dummy_bus.client.register_api(TestApi())

    async with worker(dummy_bus):
        await dummy_bus.my_company.auth.check_password.call_async(username="a", password="b")
        # The worker reports on its own what it did
        for _ in range(20):
            if len(sent.events) == 4:
                break
            await asyncio.sleep(0.05)

    assert len(sent.events) == 4, sent.events

    # Arrange messages in a dict indexed by name (makes checking results)
    event_messages = {}
    for event_message in sent.events:
        event_messages[event_message.event_name] = event_message

    # rpc_call_sent
    assert event_messages["rpc_call_sent"].api_name == "internal.metrics"
    assert event_messages["rpc_call_sent"].event_name == "rpc_call_sent"
    assert event_messages["rpc_call_sent"].kwargs["timestamp"]
    assert event_messages["rpc_call_sent"].kwargs["api_name"] == "my_company.auth"
    assert event_messages["rpc_call_sent"].kwargs["procedure_name"] == "check_password"
    assert event_messages["rpc_call_sent"].kwargs["id"]
    assert event_messages["rpc_call_sent"].kwargs["kwargs"] == {"username": "a", "password": "b"}
    assert event_messages["rpc_call_sent"].kwargs["service_name"] == "foo"
    assert event_messages["rpc_call_sent"].kwargs["process_name"] == "bar"

    # rpc_call_received
    assert event_messages["rpc_call_received"].api_name == "internal.metrics"
    assert event_messages["rpc_call_received"].event_name == "rpc_call_received"
    assert event_messages["rpc_call_received"].kwargs["timestamp"]
    assert event_messages["rpc_call_received"].kwargs["api_name"] == "my_company.auth"
    assert event_messages["rpc_call_received"].kwargs["procedure_name"] == "check_password"
    assert event_messages["rpc_call_received"].kwargs["id"]
    assert event_messages["rpc_call_received"].kwargs["service_name"] == "foo"
    assert event_messages["rpc_call_received"].kwargs["process_name"] == "bar"

    # rpc_response_sent
    assert event_messages["rpc_response_sent"].api_name == "internal.metrics"
    assert event_messages["rpc_response_sent"].event_name == "rpc_response_sent"
    assert event_messages["rpc_response_sent"].kwargs["timestamp"]
    assert event_messages["rpc_response_sent"].kwargs["api_name"] == "my_company.auth"
    assert event_messages["rpc_response_sent"].kwargs["procedure_name"] == "check_password"
    assert event_messages["rpc_response_sent"].kwargs["id"]
    assert event_messages["rpc_response_sent"].kwargs["service_name"] == "foo"
    assert event_messages["rpc_response_sent"].kwargs["process_name"] == "bar"
    assert event_messages["rpc_response_sent"].kwargs["result"] == True

    # rpc_response_received
    assert event_messages["rpc_response_received"].api_name == "internal.metrics"
    assert event_messages["rpc_response_received"].event_name == "rpc_response_received"
    assert event_messages["rpc_response_received"].kwargs["timestamp"]
    assert event_messages["rpc_response_received"].kwargs["api_name"] == "my_company.auth"
    assert event_messages["rpc_response_received"].kwargs["procedure_name"] == "check_password"
    assert event_messages["rpc_response_received"].kwargs["id"]
    assert event_messages["rpc_response_received"].kwargs["service_name"] == "foo"
    assert event_messages["rpc_response_received"].kwargs["process_name"] == "bar"


@pytest.mark.asyncio
async def test_send_event(dummy_bus: BusPath, sent):
    dummy_bus.client.plugin_registry.set_plugins(
        plugins=[MetricsPlugin(service_name="foo", process_name="bar")]
    )
    dummy_bus.client.register_api(TestApi())

    await dummy_bus.my_company.auth.my_event.fire_async(f=123)

    # First is the actual event, followed by the metrics event
    assert len(sent.events) == 2, sent.events

    # rpc_response_received
    assert sent.events[1].api_name == "internal.metrics"
    assert sent.events[1].event_name == "event_fired"
    assert sent.events[1].kwargs["timestamp"]
    assert sent.events[1].kwargs["api_name"] == "my_company.auth"
    assert sent.events[1].kwargs["event_name"] == "my_event"
    assert sent.events[1].kwargs["event_id"] == "event_id"
    assert sent.events[1].kwargs["kwargs"] == {"f": 123}
    assert sent.events[1].kwargs["service_name"] == "foo"
    assert sent.events[1].kwargs["process_name"] == "bar"


@pytest.mark.asyncio
async def test_execute_events(dummy_bus: BusPath, worker: Worker, sent):
    dummy_bus.client.register_api(TestApi())
    dummy_bus.client.plugin_registry.set_plugins(
        plugins=[MetricsPlugin(service_name="foo", process_name="bar")]
    )

    dummy_bus.client.listen_for_event(
        "example.test", "my_event", listener=lambda *a, **kw: None, listener_name="test"
    )
    async with worker(dummy_bus):
        await sent.consumed.put(
            [EventMessage(api_name="example.test", event_name="my_event", kwargs={"f": 123})]
        )
        await asyncio.sleep(0.1)

    # Arrange messages in a dict indexed by name (makes checking results)
    event_messages = {}
    for event_message in sent.events:
        event_messages[event_message.canonical_name] = event_message

    assert "internal.metrics.event_received" in event_messages
    assert "internal.metrics.event_processed" in event_messages

    # before_rpc_execution
    event = event_messages["internal.metrics.event_received"]
    assert event.api_name == "internal.metrics"
    assert event.event_name == "event_received"
    assert event.kwargs.pop("timestamp")
    assert event.kwargs == {
        "api_name": "example.test",
        "event_name": "my_event",
        "event_id": "event_id",
        "kwargs": {"f": 123},
        "service_name": "foo",
        "process_name": "bar",
    }

    # after_rpc_execution
    event = event_messages["internal.metrics.event_processed"]
    assert event.api_name == "internal.metrics"
    assert event.event_name == "event_processed"
    assert event.kwargs.pop("timestamp")
    assert event.kwargs == {
        "api_name": "example.test",
        "event_name": "my_event",
        "event_id": "event_id",
        "kwargs": {"f": 123},
        "service_name": "foo",
        "process_name": "bar",
    }
