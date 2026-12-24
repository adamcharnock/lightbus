"""The schema which services share through Redis"""

import json
import time

import pytest

from harness import HERE, wait_for

SERVER = """
bus = lightbus.create()
bus.client.register_api(ShopApi())
"""
SCHEMA = {
    "rpcs": {
        "add": {
            "parameters": {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "title": "RPC my.shop.add() parameters",
                "type": "object",
                "additionalProperties": False,
                "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}},
                "required": ["a", "b"],
            },
            "response": {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "title": "RPC my.shop.add() response",
                "type": "integer",
            },
        },
    },
    "events": {
        "order_placed": {
            "parameters": {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "title": "Event my.shop.order_placed parameters",
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "order_id": {"type": "integer"},
                    "note": {"type": "string", "default": ""},
                },
                "required": ["order_id"],
            },
        },
        "order_shipped": {
            "parameters": {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "title": "Event my.shop.order_shipped parameters",
                "type": "object",
                "additionalProperties": False,
                "properties": {"order_id": {}},
                "required": ["order_id"],
            },
        },
    },
}


def test_stored_schema(service, redis_client, wait_until_listening):
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    assert redis_client.smembers("schemas") == {
        b"my.shop",
        b"internal.state",
        b"internal.metrics",
    }
    assert redis_client.type("schema:my.shop") == b"string"
    assert 50 < redis_client.ttl("schema:my.shop") <= 60
    schema = json.loads(redis_client.get("schema:my.shop"))
    assert set(schema["rpcs"]) == {"add", "add_async", "fail", "wait_for"}
    assert schema["rpcs"]["add"] == SCHEMA["rpcs"]["add"]
    assert schema["events"] == SCHEMA["events"]


def test_schema_types(service, redis_client):
    """The schema of each type of hint"""
    result = service.run_client("""
        import dataclasses, datetime, decimal, enum, typing, uuid
        from lightbus.schema.schema import api_to_schema

        class Colour(enum.Enum):
            RED = "red"
            BLUE = "blue"
        class Point(typing.NamedTuple):
            x: int
            y: typing.Optional[str] = None
        @dataclasses.dataclass
        class Data:
            point: Point
        class Custom:
            pass
        hints = '''
            int; float; str; bool; bytes; None; typing.Any; list; dict; tuple; set;
            decimal.Decimal; datetime.datetime; datetime.date; uuid.UUID; complex; Colour; Point;
            Data; Custom; typing.Optional[int]; typing.Union[int, str]; typing.List[int];
            typing.Dict[str, int]; typing.Tuple[int, str]; typing.Set[int]; list[int]
        '''.split(";")
        hints = {hint.strip(): eval(hint.strip()) for hint in hints}
        class TypesApi(lightbus.Api):
            event = lightbus.Event([lightbus.Parameter(f"p{i}", h) for i, h in enumerate(hints.values())])
            class Meta:
                name = "types"
        properties = api_to_schema(TypesApi())["events"]["event"]["parameters"]["properties"]
        result = {h: properties[f"p{i}"] for i, h in enumerate(hints)}
        """)
    assert result == json.loads((HERE / "expected_schema_types.json").read_text())


def test_schema_is_refreshed(service, redis_client, wait_until_listening):
    """Workers renew the schema before it expires. Without it, others cannot call the API."""
    config = service.config()
    config["bus"]["schema"]["ttl"] = 2
    service.start_worker(SERVER, config=config)
    wait_until_listening(rpcs=1)
    renewed = redis_client.get("schema:my.shop")
    redis_client.set("schema:my.shop", "old", ex=2)
    wait_for(lambda: redis_client.get("schema:my.shop") == renewed)
    assert redis_client.ttl("schema:my.shop") <= 2


def test_schemas_of_two_services(service, wait_until_listening):
    """Clients learn of an API from the worker which serves it"""
    service.start_worker("""
        class ItemsApi(lightbus.Api):
            class Meta:
                name = "my.items"
            def count(self, kind: str) -> int:
                return 7

        bus = lightbus.create()
        bus.client.register_api(ItemsApi())
        """)
    wait_until_listening(rpcs=1)
    result = service.run_client("""
        result = [bus.my.items.count(kind="a"), attempt(bus.my.items.count, kind=1)]
        """)
    assert result == [7, "ValidationError"]


def test_validation_can_be_turned_off(service, redis_client):
    config = service.config()
    config["apis"]["default"]["validate"] = {"outgoing": False, "incoming": False}
    result = service.run_client(
        "result = attempt(bus.my.shop.order_placed.fire, order_id='x')", config=config
    )
    assert result == "ok"
    assert redis_client.xlen("my.shop.*:stream") == 1


def test_call_to_unknown_api(service):
    """An API which nobody serves is only noticed by the lack of an answer"""
    assert service.run_client("result = attempt(bus.other.api.call)") == "LightbusTimeout"


NEW_SHOP_API = """
class ShopApi(lightbus.Api):
    order_placed = lightbus.Event(parameters=["order_id", "colour"])

    class Meta:
        name = "my.shop"

    def add(self, a: int, b: int, c: int = 0) -> int:
        return a + b + c
"""


@pytest.mark.fixed_after_1_3_0a6
def test_event_of_a_newer_service(service, redis_client, wait_until_listening):
    """The listener loads the schema again before it refuses an event"""
    service.run_client("bus.my.shop.order_placed.fire(order_id=1)")
    worker = service.start_worker("""
bus = lightbus.create()

@bus.client.on_start()
def on_start(**kwargs):
    bus.my.shop.order_placed.listen(handle, listener_name="handle")

def handle(event, order_id, **others):
    record("handled", order_id=order_id, others=others)
""")
    wait_until_listening(events=1)
    service.run_client(NEW_SHOP_API + """
bus = lightbus.create()
bus.client.register_api(ShopApi())
bus.my.shop.order_placed.fire(order_id=2, colour="red")
""")
    [handled] = service.wait_for_records("handled")
    assert [handled["order_id"], handled["others"]] == [2, {"colour": "red"}]
    assert worker.is_running()


@pytest.mark.fixed_after_1_3_0a6
def test_schema_in_a_client_is_refreshed(service, redis_client, wait_until_listening):
    """A client which runs for long learns about services which start later"""
    config = service.config()
    config["bus"]["schema"]["ttl"] = 1
    client = service.start_client(
        """
        bus = lightbus.create()
        lightbus.utilities.async_tools.block(bus.client.lazy_load_now())
        record("loaded")
        wait_until_released("client")
        time.sleep(1.2)
        result = attempt(bus.my.shop.add.call, a="not a number", b=1)
        """,
        config=config,
    )
    service.wait_for_records("loaded")
    service.start_worker(SERVER, config=config)
    wait_until_listening(rpcs=1)
    service.release("client")
    assert client.result() == "ValidationError"


def test_schemas_away(service, redis_client):
    """A client which has schemas can go on without the Redis server which stores them"""
    result = service.run_client("""
        async def fail():
            raise ConnectionError("No connection")

        result = [attempt(bus.my.shop.order_placed.fire, order_id=1)]
        bus.client.schema.load_from_bus = fail
        bus.client.schema.max_age_seconds = 0.01
        time.sleep(0.02)
        result.append(attempt(bus.my.shop.order_placed.fire, order_id=2))
        """)
    assert result == ["ok", "ok"]


@pytest.mark.fixed_after_1_3_0a6
def test_validate_response(service):
    """It checks the response, not the parameters"""
    result = service.run_client("""
        from lightbus.utilities.async_tools import block

        block(bus.client.lazy_load_now())
        result = [attempt(bus.my.shop.add.validate_response, response=r) for r in (3, "x")]
        """)
    assert result == ["ok", "ValidationError"]


def test_service_is_away_for_longer_than_its_schema(service, wait_until_listening):
    """Its callers still know the API, also with strict validation"""
    config = service.config()
    config["bus"]["schema"]["ttl"] = 1
    config["apis"]["default"]["strict_validation"] = True
    worker = service.start_worker(SERVER, config=config)
    wait_until_listening(rpcs=1)
    client = service.start_client(
        """
        bus = lightbus.create()
        result = [bus.my.shop.add(a=1, b=1)]
        record("called")
        wait_until_released("call")
        result.append(bus.my.shop.add(a=1, b=2))
        """,
        config=config,
    )
    service.wait_for_records("called")
    worker.kill()
    time.sleep(2)
    service.release("call")
    time.sleep(1)
    service.start_worker(SERVER, config=config)
    assert client.result() == [2, 3]


def test_service_is_away_when_a_call_to_another_one_is_refused(service, redis_client):
    """The client then loads the schemas again, but still knows those which are gone"""
    config = service.config()
    config["apis"]["default"]["strict_validation"] = True
    service.start_worker(SERVER + "bus.client.register_api(OtherApi())", config=config)
    wait_for(lambda: redis_client.exists("schema:my.other", "schema:my.shop") == 2)
    client = service.start_client(
        """
        bus = lightbus.create()
        result = [attempt(bus.my.other.ping)]
        record("called")
        wait_until_released("call")
        result.append(attempt(bus.my.shop.add, a="not a number", b=1))
        result.append(attempt(bus.my.other.ping))
        """,
        config=config,
    )
    service.wait_for_records("called")
    redis_client.delete("schema:my.other")
    service.release("call")
    assert client.result() == ["ok", "ValidationError", "ok"]
