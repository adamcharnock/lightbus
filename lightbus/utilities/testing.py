import logging
from contextlib import ContextDecorator
from functools import wraps

from typing import List, Dict, Tuple, TypeVar, Type

from lightbus import (
    RpcTransport,
    EventTransport,
    SchemaTransport,
    ResultTransport,
    RpcMessage,
    ResultMessage,
    EventMessage,
)
from lightbus.config import Config
from lightbus.path import BusPath
from lightbus.transports.registry import TransportRegistry

_registry: Dict[str, List] = {}
logger = logging.getLogger(__name__)


class MockResult:
    """Utility for mocking bus calls

    This is the context variable provided when using the BusMocker utility.

    Examples:

        # bus_mock will be a MockResult
        with bus_mocker as bus_mock:
            # ... do stuff with the bus ...
            bus_mock.assertEventFired()

    """

    def __init__(self, mock_responses: dict, mock_events: set):
        self.mock_responses = mock_responses
        self.mock_events = mock_events
        # All messages sent, including those which the mocker did not expect and has refused
        self.event_messages: List[EventMessage] = []
        self.rpc_messages: List[RpcMessage] = []

    def assertEventFired(self, full_event_name, *, times=None):
        event_names_fired = self.eventNamesFired
        if times is None or times > 0:
            assert (  # nosec
                full_event_name in event_names_fired
            ), f"Event {full_event_name} was never fired. Fired events were: {', '.join(event_names_fired)}"

        if times is not None:
            total_times_fired = len([v for v in event_names_fired if v == full_event_name])
            assert total_times_fired == times, (  # nosec
                f"Event fired the incorrect number of times. "
                f"Expected {times}, actual {total_times_fired}"
            )

    assert_events_fired = assertEventFired

    def assertEventNotFired(self, full_event_name):
        assert (
            full_event_name not in self.eventNamesFired
        ), f"Event {full_event_name} was unexpectedly fired"

    assert_event_not_fired = assertEventNotFired

    def getEventMessages(self, full_event_name=None) -> List[EventMessage]:
        return [
            message
            for message in self.event_messages
            if full_event_name in (None, message.canonical_name)
        ]

    get_event_messages = getEventMessages

    def mockEventFiring(self, full_event_name: str):
        self.mock_events.add(full_event_name)

    mock_event_firing = mockEventFiring

    def assertRpcCalled(self, full_rpc_name, *, times=None):
        rpc_names_called = self.rpcNamesCalled
        if times is None or times > 0:
            assert (
                full_rpc_name in rpc_names_called
            ), f"RPC {full_rpc_name} was never called. Called RPCs were: {set(rpc_names_called)}"

        if times is not None:
            total_times_called = len([v for v in rpc_names_called if v == full_rpc_name])
            assert total_times_called == times, (  # nosec
                f"RPC {full_rpc_name} called the incorrect number of times. "
                f"Expected {times}, actual {total_times_called}"
            )

    assert_rpc_called = assertRpcCalled

    def assertRpcNotCalled(self, full_rpc_name):
        assert (
            full_rpc_name not in self.rpcNamesCalled
        ), f"Event {full_rpc_name} was unexpectedly fired"

    assert_rpc_not_called = assertRpcNotCalled

    def getRpcMessages(self, full_rpc_name=None) -> List[RpcMessage]:
        return [
            message
            for message in self.rpc_messages
            if full_rpc_name in (None, message.canonical_name)
        ]

    get_rpc_messages = getRpcMessages

    def mockRpcCall(self, full_rpc_name, result=None, **rpc_result_message_kwargs):
        self.mock_responses[full_rpc_name] = dict(result=result, **rpc_result_message_kwargs)

    mock_rpc_call = mockRpcCall

    @property
    def eventNamesFired(self) -> List[str]:
        return [c.canonical_name for c in self.getEventMessages()]

    event_names_fired = eventNamesFired

    @property
    def rpcNamesCalled(self) -> List[str]:
        return [c.canonical_name for c in self.getRpcMessages()]

    rpc_names_called = rpcNamesCalled

    def __repr__(self):
        return f"<MockResult: events: {len(self.getEventMessages())}, rpcs: {len(self.getRpcMessages())}>"


class BusMocker(ContextDecorator):
    def __init__(self, bus: BusPath, require_mocking=True):
        self.bus = bus
        self.require_mocking = require_mocking
        self.old_transport_registries: List[TransportRegistry] = []

    def __call__(self, func):
        # Overriding ContextDecorator.__call__ to pass the mock
        # result to the function. This is exactly the same as the parent
        # implementation except we pass mock_result into func().
        @wraps(func)
        def inner(*args, **kwds):
            with self._recreate_cm() as mock_result:
                return func(*args, mock_result, **kwds)

        return inner

    def __enter__(self):
        """Start of a context where all the bus' transports have been replaced with mocks"""

        old_registry = self.bus.client.event_client.transport_registry
        mock_result = MockResult(mock_responses={}, mock_events=set())
        # A mocker around this one sees the same messages
        results = [*getattr(old_registry, "mock_results", []), mock_result]

        # Create our transport classes, into which we inject our mutable structures
        TestRpcTransport = make_test_rpc_transport(results)
        TestResultTransport = make_test_result_transport(mock_result.mock_responses)
        TestEventTransport = make_test_event_transport(mock_result.mock_events, results)
        TestSchemaTransport = make_test_schema_transport()

        new_registry = TransportRegistry()
        new_registry.mock_results = results
        new_registry.set_schema_transport(
            TestSchemaTransport, TestSchemaTransport.Config(), self.bus.client.config
        )

        for api_name in old_registry._registry:
            new_registry.set_rpc_transport(
                api_name, TestRpcTransport, TestRpcTransport.Config(), self.bus.client.config
            )
            new_registry.set_result_transport(
                api_name,
                TestResultTransport,
                TestResultTransport.Config(require_mocking=self.require_mocking),
                self.bus.client.config,
            )
            new_registry.set_event_transport(
                api_name,
                TestEventTransport,
                TestEventTransport.Config(require_mocking=self.require_mocking),
                self.bus.client.config,
            )

        self.old_transport_registries.append(old_registry)
        self._use_transports(new_registry)
        return mock_result

    def __exit__(self, exc_type, exc, exc_tb):
        """Restores the bus back to its original state"""
        self._use_transports(self.old_transport_registries.pop())

    def _use_transports(self, transport_registry: TransportRegistry):
        self.bus.client.event_client.transport_registry = transport_registry
        self.bus.client.rpc_result_client.transport_registry = transport_registry


bus_mocker = BusMocker

T = TypeVar("T")


def make_test_rpc_transport(mock_results: List[MockResult]):
    class TestRpcTransport(RpcTransport):
        async def call_rpc(self, rpc_message, options: dict):
            for mock_result in mock_results:
                mock_result.rpc_messages.append(rpc_message)

        async def consume_rpcs(self, apis):
            raise NotImplementedError("Not yet supported by mocks")

    return TestRpcTransport


def make_test_result_transport(mock_responses: Dict[str, dict]):
    class TestResultTransport(ResultTransport):
        _mock_responses: Dict[str, dict] = mock_responses

        def __init__(self, require_mocking=True):
            super().__init__()
            self.mock_responses = mock_responses
            self.require_mocking = require_mocking

        @classmethod
        def from_config(cls: Type[T], config: "Config", require_mocking: bool = True) -> T:
            return cls(require_mocking=require_mocking)

        async def get_return_path(self, rpc_message):
            return "test://"

        async def send_result(self, rpc_message, result_message, return_path):
            raise NotImplementedError("Not yet supported by mocks")

        async def receive_result(self, rpc_message, return_path, options):
            if self.require_mocking:
                assert rpc_message.canonical_name in self.mock_responses, (
                    f"RPC {rpc_message.canonical_name} unexpectedly called. "
                    f"Perhaps you need to use mockRpcCall() to ensure the mocker expects this call."
                )

            if rpc_message.canonical_name in self.mock_responses:
                kwargs = self.mock_responses[rpc_message.canonical_name].copy()
                kwargs.setdefault("api_name", rpc_message.api_name)
                kwargs.setdefault("procedure_name", rpc_message.procedure_name)
                kwargs.setdefault("rpc_message_id", rpc_message.id)
                return ResultMessage(**kwargs)
            else:
                return ResultMessage(
                    result=None,
                    rpc_message_id="1",
                    api_name=rpc_message.api_name,
                    procedure_name=rpc_message.procedure_name,
                )

    return TestResultTransport


def make_test_event_transport(mock_events: set, mock_results: List[MockResult]):
    class TestEventTransport(EventTransport):
        _mock_events: set = mock_events

        def __init__(self, require_mocking=True):
            super().__init__()
            self.mock_events = mock_events
            self.require_mocking = require_mocking

        @classmethod
        def from_config(cls: Type[T], config: "Config", require_mocking: bool = True) -> T:
            return cls(require_mocking=require_mocking)

        async def send_event(self, event_message, options):
            for mock_result in mock_results:
                mock_result.event_messages.append(event_message)

            if self.require_mocking:
                assert event_message.canonical_name in self.mock_events, (
                    f"Event {event_message.canonical_name} unexpectedly fired. "
                    f"Perhaps you need to use mockEventFiring() to ensure the mocker expects this call."
                )

        async def consume(self, listen_for: List[Tuple[str, str]], listener_name: str, **kwargs):
            """Consume RPC events for the given API"""
            raise NotImplementedError("Not yet supported by mocks")

    return TestEventTransport


def make_test_schema_transport():
    class TestSchemaTransport(SchemaTransport):
        def __init__(self):
            self.schemas = {}

        async def store(self, api_name: str, schema: Dict, ttl_seconds: int):
            self.schemas[api_name] = schema

        async def ping(self, api_name: str, schema: Dict, ttl_seconds: int):
            pass

        async def load(self) -> Dict[str, Dict]:
            return self.schemas

    return TestSchemaTransport
