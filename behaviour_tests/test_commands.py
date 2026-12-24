"""The other commands"""

import json

import pytest
import yaml

from harness import HERE

SERVER = """
bus = lightbus.create()
bus.client.register_api(ShopApi())
"""


def inspect(service, *args):
    # Keeps a cache in the home directory
    return service.run_command("inspect", "--bus=bus", *args, env={"HOME": str(service.directory)})


@pytest.fixture
def events(service, wait_until_listening):
    worker = service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    return service.run_client("""
        result = []
        for i in (1, 2):
            message = bus.my.shop.order_placed.fire(order_id=i, note="x")
            result.append([message.id, message.native_id])
        bus.my.shop.order_shipped.fire(order_id={"address": {"city": "London"}})
        """)


def test_version(service):
    result = service.run_command("version")
    assert (result.returncode, result.stdout.strip()[:2]) == (0, "1.")


def test_no_command(service):
    result = service.run_command()
    assert result.returncode == 2


def test_inspect(service, events):
    result = inspect(service)
    assert result.returncode == 0, result.stderr
    lines = [json.loads(line) for line in result.stdout.splitlines()]
    id, native_id = events[1]
    assert [json.loads(line[":order_id"]) for line in lines] == [
        {"address": {"city": "London"}},
        2,
        1,
    ]
    assert lines[1] == {
        "id": id,
        "api_name": "my.shop",
        "event_name": "order_placed",
        "version": 1,
        "stream": "my.shop.*:stream",
        "native_id": native_id,
        "consumer_group": None,
        ":order_id": "2",
        ":note": '"x"',
    }


@pytest.mark.parametrize(
    "arguments,count",
    [
        (["--event=order_placed"], 2),
        (["--event=nothing"], 0),
        (["--api=my.shop"], 3),
        (["--json-path=order_id.address.city=London"], 1),
        (["--id={0}"], 1),
        (["--native-id={1}"], 1),
    ],
)
def test_inspect_filters(service, events, arguments, count):
    result = inspect(service, *[a.format(*events[0]) for a in arguments])
    assert result.returncode == 0, result.stderr
    assert len(result.stdout.splitlines()) == count


@pytest.mark.parametrize("format", ["pretty", "human"])
def test_inspect_formats(service, events, format):
    result = inspect(service, f"--format={format}", "--event=order_shipped")
    assert result.returncode == 0, result.stderr
    assert "London" in result.stdout


@pytest.mark.questionable
def test_inspect_by_version_fails(service, events):
    result = inspect(service, "--version=1")
    assert result.returncode == 1
    assert "AttributeError: 'Namespace' object has no attribute 'json'" in result.stderr


def test_inspect_unknown_api(service, events):
    result = inspect(service, "--api=nothing")
    assert result.returncode == 1
    assert "Specified API was not found" in result.stderr


def test_dumpschema(service, events, redis_client):
    result = service.run_command("dumpschema", "--bus=bus")
    assert result.returncode == 0, result.stderr
    schemas = json.loads(result.stdout)
    stored = json.loads(redis_client.get("schema:my.shop"))
    assert schemas["my.shop"] == stored
    directory = service.directory / "schema"
    directory.mkdir()
    result = service.run_command("dumpschema", "--bus=bus", f"--out={directory}")
    assert result.returncode == 0, result.stderr
    assert json.loads((directory / "my.shop.json").read_text()) == {"my.shop": stored}


def test_dumpconfigschema(service):
    result = service.run_command("dumpconfigschema")
    assert result.returncode == 0, result.stderr
    schema = json.loads(result.stdout)
    assert schema == json.loads((HERE / "expected_config_schema.json").read_text())


def test_configuration_in_yaml(service, redis_client, wait_until_listening):
    path = service.directory / "config.yaml"
    path.write_text(yaml.safe_dump(service.config()))
    service.start_worker(SERVER, f"--config={path}", env={"LIGHTBUS_CONFIG": None})
    wait_until_listening(rpcs=1)


@pytest.mark.parametrize("config", [{"nonsense": 1}, {"apis": {"default": {"nonsense": 1}}}])
def test_invalid_configuration(service, config):
    worker = service.start_worker(SERVER, config=config)
    assert worker.wait() == 1
    assert "jsonschema.exceptions.ValidationError" in worker.output


def test_error_in_bus_module(service):
    worker = service.start_worker("raise ValueError('broken')")
    assert worker.wait() == 1
    assert "ValueError: broken" in worker.output


@pytest.mark.questionable
@pytest.mark.parametrize(
    "module,error",
    [
        ("import does_not_exist", "No module named 'does_not_exist'"),
        ("x = 1", "contains no attribute named 'bus'"),
        ("bus = 1", "We expected a BusPath instance, but found 'int'"),
    ],
)
def test_bad_bus_module(service, module, error):
    """The exit code is 0, as if all was well"""
    worker = service.start_worker(module)
    assert worker.wait() == 0
    assert error in worker.output


def test_shell(service, events):
    result = service.run_command(
        "shell", "--bus=bus", input="print('result', bus.my.shop.add(a=1, b=2))\n"
    )
    assert "result 3" in result.stdout or "bpython" in result.stderr + result.stdout


@pytest.mark.fixed_after_1_3_0a6
def test_inspect_with_invalid_query(service, events):
    result = inspect(service, "--json-path=order_id[(=1")
    assert result.returncode == 1
    assert "Invalid json query" in result.stderr
    assert "Traceback" not in result.stderr
