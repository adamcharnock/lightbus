"""The schema which services share through Redis"""

import json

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
