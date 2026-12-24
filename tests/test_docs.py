"""Runs the code examples of the documentation

Each example has to work on its own. If one cannot, then the line above it in the Markdown file is a
comment with the reason: <!-- not run: ... -->. It must still be valid Python.
"""

import ast
import asyncio
import inspect
import json
import re
import sys
import unittest
from pathlib import Path
from textwrap import dedent
from types import CodeType, ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pytest
import yaml

import lightbus
from lightbus import Api, Event
from lightbus.commands import parse_args
from lightbus.config import Config, structure
from lightbus.message import ResultMessage
from lightbus.schema.schema import api_to_schema
from lightbus.transports import RedisResultTransport, RedisRpcTransport
from lightbus.transports.registry import get_transport

pytestmark = pytest.mark.integration

ROOT = Path(__file__).parent.parent
FILES = [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md"))]
BLOCK = re.compile(r"^( *)(<!-- not run: .+ -->\n *)?``` ?(\w+)\n(.*?)^ *```", re.M | re.S)


# The APIs which the examples use


class AuthApi(Api):
    user_registered = Event(parameters=("username", "email"))
    user_created = Event(parameters=("username", "email"))
    user_updated = Event(parameters=("username", "new_email"))
    user_deleted = Event(parameters=("username",))

    class Meta:
        name = "auth"

    def check_password(self, username, password): ...


class CompetitorPricesApi(Api):
    changed = Event(parameters=("price",))

    class Meta:
        name = "competitor_prices"


class CustomersApi(Api):
    new_customer = Event(parameters=("customer_name", "email"))

    class Meta:
        name = "customers"


class StoreApi(Api):
    page_viewed = Event(parameters=("url",))

    class Meta:
        name = "store"


class SupportCaseApi(Api):
    case_created = Event(parameters=("id", "sender", "subject", "body"))

    class Meta:
        name = "support.case"

    def get(self, id): ...


class UserApi(Api):
    user_signed_up = Event(parameters=("email", "username"))

    class Meta:
        name = "user"


# Imported by the examples, but not needed to see whether these are right
STUBS = [
    *("django", "django.contrib", "django.contrib.auth", "django.contrib.auth.models"),
    *("django.db", "flask", "my_app", "my_app.models", "my_app.somewhere"),
    *("my_handlers", "my_project", "my_service"),
]


def find_blocks(*languages, only_runnable=True):
    for file in FILES:
        text = file.read_text(encoding="utf8")
        for match in BLOCK.finditer(text):
            _, not_run, language, source = match.groups()
            if language in languages and not (not_run and only_runnable):
                line = text.count("\n", 0, match.start(4)) + 1
                name = f"{file.relative_to(ROOT)}:{line}"
                yield pytest.param(dedent(source), id=name)


def compile_example(source: str) -> CodeType:
    return compile(source, "<example>", "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)


@pytest.fixture
def config(redis_server_url):
    redis = {"redis": {"url": redis_server_url}}
    transports = {f"{type_}_transport": redis for type_ in ("event", "rpc", "result")}
    return Config.load_dict(
        {"apis": {"default": transports}, "bus": {"schema": {"transport": redis}}}
    )


@pytest.fixture
def bus(config, monkeypatch):
    """What the examples get from `from bus import bus`. Nobody serves RPCs, so all return True."""

    async def call_rpc(self, rpc_message, options):
        pass

    async def receive_result(self, rpc_message, return_path, options):
        return ResultMessage(
            result=True,
            rpc_message_id=rpc_message.id,
            api_name=rpc_message.api_name,
            procedure_name=rpc_message.procedure_name,
        )

    monkeypatch.setattr(RedisRpcTransport, "call_rpc", call_rpc)
    monkeypatch.setattr(RedisResultTransport, "receive_result", receive_result)

    # No example may use the default configuration, as that could be somebody's real Redis
    monkeypatch.setenv("LIGHTBUS_CONFIG", "used by all examples")
    monkeypatch.setattr(Config, "load_file", lambda file_path: config)

    monkeypatch.setenv("DJANGO_SETTINGS_MODULE", "settings")
    monkeypatch.setattr("builtins.input", lambda prompt: "something")
    for name in STUBS:
        monkeypatch.setitem(sys.modules, name, MagicMock())
    monkeypatch.setitem(sys.modules, "django.test", SimpleNamespace(TestCase=unittest.TestCase))

    bus = lightbus.create()
    for api in Api.__subclasses__():
        if api.__module__ == __name__:
            bus.client.register_api(api())
    for name in ("bus", "my_project.bus", "my_service.bus"):
        monkeypatch.setitem(sys.modules, name, SimpleNamespace(bus=bus))
    monkeypatch.setitem(sys.modules, "my_apis", SimpleNamespace(TicketApi=SupportCaseApi))
    yield bus
    bus.client.close()


def run_worker(bus: lightbus.BusPath) -> int:
    async def stop_soon():
        await asyncio.sleep(0.1)
        bus.client.request_shutdown()

    bus.client.add_background_task(stop_soon())
    return bus.client.run_forever()


def check_listeners(example_bus: lightbus.BusPath, bus: lightbus.BusPath):
    """Can the handlers be called with the parameters of their events?"""
    for listener in example_bus.client.event_client._event_listeners:
        for api_name, event_name in listener.events:
            event = bus.client.api_registry.get(api_name).get_event(event_name)
            inspect.signature(listener.callable).bind("event", **dict.fromkeys(event.parameters))


@pytest.mark.parametrize("source", find_blocks("python", "python3", only_runnable=False))
def test_python_is_valid(source):
    compile_example(source)


@pytest.mark.parametrize("source", find_blocks("python", "python3"))
def test_python_runs(source, bus, monkeypatch):
    module = ModuleType("example")
    monkeypatch.setitem(sys.modules, "example", module)
    coroutine = eval(compile_example(source), module.__dict__)
    if coroutine:
        asyncio.run(coroutine)

    for name, value in list(vars(module).items()):
        if name.startswith("test_"):
            value()

    example_bus = getattr(module, "bus", bus)
    if example_bus is not bus:
        assert run_worker(example_bus) == 0
    check_listeners(example_bus, bus)


@pytest.mark.parametrize("source", find_blocks("yaml"))
def test_configuration_loads(source):
    Config.load_yaml(source)


def test_transport_options():
    """Each option is documented, with the right default"""
    text = (ROOT / "docs/reference/transport-configuration.md").read_text(encoding="utf8")
    for type_ in ("Event", "RPC", "Result", "Schema"):
        section = text.split(f"## Redis {type_} Transport configuration")[1].split("\n## ")[0]
        transport = get_transport(type_.lower(), "redis")
        defaults = transport.Config()._asdict()
        assert set(re.findall(r"^### `(\w+)`", section, re.M)) == set(defaults)
        for name, default in re.findall(r"### `(\w+)`\n\n\*Type.*default: `(.+?)`", section):
            assert defaults[name] == yaml.safe_load(default), (type_, name)


def test_api_options():
    text = (ROOT / "docs/reference/configuration.md").read_text(encoding="utf8")
    config = {**vars(structure.ApiConfig), **structure.ApiValidationConfig()._asdict()}
    config.update(structure.SchemaConfig()._asdict(), log_level=structure.LogLevelEnum.INFO.value)
    options = re.findall(r"^\* `(\w+)` \(default:? `(.+?)`\)", text, re.M)
    assert len(options) > 8
    for name, default in options:
        assert config[name] == yaml.safe_load(default), name


@pytest.mark.parametrize("command", ["run", "shell", "inspect", "dumpschema", "dumpconfigschema"])
def test_command_line_options(command, capsys):
    with pytest.raises(SystemExit):
        parse_args([command, "--help"])
    text = (ROOT / f"docs/reference/command-line-use/{command}.md").read_text(encoding="utf8")
    documented = text.split("\nusage: ")[1]
    option = r"--[a-z-]+"
    assert set(re.findall(option, documented)) == set(re.findall(option, capsys.readouterr().out))


def test_schema_example():
    text = (ROOT / "docs/reference/protocols/schema.md").read_text(encoding="utf8")
    blocks = [(language, source) for _, _, language, source in BLOCK.findall(text)]
    api = {}
    exec(dict(reversed(blocks))["python3"], api)
    schema = re.sub(r"^ *//.*", "", dict(reversed(blocks))["json"], flags=re.M)
    assert json.loads(schema) == {"my_company.auth": api_to_schema(api["AuthApi"]())}
