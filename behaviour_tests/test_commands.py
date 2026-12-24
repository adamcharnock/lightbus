"""The other commands"""

import fcntl
import json
import os
import pty
import select
import struct
import subprocess
import termios
import time
from signal import SIGINT

import pytest
import yaml

from harness import HERE, wait_for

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


@pytest.mark.fixed_after_1_3_0a6
@pytest.mark.parametrize(
    "arguments,count",
    [
        (["--event=order_p*"], 2),
        (["--event=*"], 3),
        (["--event=x*"], 0),
        (["--api=my.*"], 3),
        (["--json-path=order_id=1"], 1),
        (["--json-path=order_id<=1"], 1),
        (["--json-path=order_id>=1"], 2),
        (["--json-path=order_id!=1"], 2),
        (["--json-path=note!=y"], 2),
        (["--json-path=order_id=x"], 0),
        (["--version=1"], 3),
        (["--version=>=1"], 3),
        (["--version=<1"], 0),
    ],
)
def test_inspect_more_filters(service, events, arguments, count):
    result = inspect(service, *arguments)
    assert result.returncode == 0, result.stderr
    assert len(result.stdout.splitlines()) == count


def shown_ids(output):
    return [json.loads(json.loads(line)[":order_id"]) for line in output.splitlines()]


def fire_from(service, first, last):
    service.run_client(
        f"for i in range({first}, {last + 1}): bus.my.shop.order_placed.fire(order_id=i)"
    )


@pytest.mark.fixed_after_1_3_0a6
def test_inspect_again(service, wait_until_listening):
    """Each event is shown once, also if they were fired within the same millisecond"""
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    service.run_client("""
        from lightbus.utilities.async_tools import block

        async def main():
            await asyncio.gather(
                *[bus.my.shop.order_placed.fire_async(order_id=i) for i in range(50)]
            )

        block(main())
        """)
    for _ in range(2):
        assert sorted(shown_ids(inspect(service).stdout)) == list(range(50))
    fire_from(service, 50, 51)
    assert sorted(shown_ids(inspect(service).stdout)) == list(range(52))
    assert sorted(shown_ids(inspect(service, "--cache-only").stdout)) == list(range(52))


@pytest.mark.fixed_after_1_3_0a6
def test_inspect_after_an_interrupted_run(service, wait_until_listening):
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    fire_from(service, 1, 300)
    (service.directory / "interrupted.py").write_text("""
import lightbus.commands.inspect
from bus import *

count = 0
original = lightbus.commands.inspect.Command.output

def output(self, *args, **kwargs):
    global count
    count += 1
    if count == 10:
        raise KeyboardInterrupt()
    original(self, *args, **kwargs)

lightbus.commands.inspect.Command.output = output
""")
    result = service.run_command(
        "inspect", "--bus=interrupted", env={"HOME": str(service.directory)}
    )
    assert shown_ids(result.stdout) == list(range(300, 291, -1))
    assert shown_ids(inspect(service).stdout) == list(range(300, 0, -1))


@pytest.mark.fixed_after_1_3_0a6
def test_inspect_another_redis(service, redis_server, wait_until_listening):
    """The cache belongs to one database of one Redis"""
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    fire_from(service, 1, 2)
    assert shown_ids(inspect(service).stdout) == [2, 1]
    service.redis_url = redis_server.url.replace("/0", "/3")
    service.start_worker(SERVER, config=service.config())
    wait_until_listening(rpcs=2)
    fire_from(service, 7, 7)
    assert shown_ids(inspect(service).stdout) == [7]


@pytest.mark.fixed_after_1_3_0a6
def test_inspect_with_one_stream_per_event(service, wait_until_listening):
    service.start_worker(SERVER, config=service.config(stream_use="per_event"))
    wait_until_listening(rpcs=1)
    fire_from(service, 1, 2)
    service.run_client("bus.my.shop.order_shipped.fire(order_id=3)")
    assert sorted(shown_ids(inspect(service).stdout)) == [1, 2, 3]
    assert shown_ids(inspect(service, "--event=*placed").stdout) == [2, 1]


@pytest.mark.fixed_after_1_3_0a6
def test_inspect_follow(service, wait_until_listening):
    service.start_worker(SERVER)
    wait_until_listening(rpcs=1)
    fire_from(service, 1, 5)
    output = service.directory / "follow"
    with output.open("w") as f:
        process = subprocess.Popen(
            [service.lightbus, "inspect", "--bus=bus", "--follow", "--api=my.shop"],
            cwd=service.directory,
            env=service.environment(HOME=str(service.directory)),
            stdout=f,
        )
    try:
        wait_for(lambda: len(shown_ids(output.read_text())) == 5)
        fire_from(service, 6, 7)
        wait_for(lambda: len(shown_ids(output.read_text())) >= 7)
        # Two more rounds, which find nothing
        time.sleep(2.5)
        assert sorted(shown_ids(output.read_text())) == [1, 2, 3, 4, 5, 6, 7]
        process.send_signal(SIGINT)
        assert process.wait(5) == 0
    finally:
        process.kill()


@pytest.mark.fixed_after_1_3_0a6
def test_inspect_shows_casting(service, events):
    service.write(
        "listening",
        SERVER + """
@bus.client.on_start()
def on_start(**kwargs):
    bus.my.shop.order_placed.listen(handle, listener_name="handle")

def handle(event, order_id: str, note):
    pass
""",
    )
    result = service.run_command(
        *("inspect", "--bus=listening", "--event=order_placed", "--format=human", "--show-casting"),
        env={"HOME": str(service.directory)},
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.count("Received a 'int', casted to a 'str', result was a 'str'") == 2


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
    """In a terminal, as bpython does not offer the bus otherwise"""
    terminal, end_of_shell = pty.openpty()
    rows_and_columns = struct.pack("HHHH", 40, 120, 0, 0)
    fcntl.ioctl(end_of_shell, termios.TIOCSWINSZ, rows_and_columns)
    shell = subprocess.Popen(
        [service.lightbus, "shell", "--bus=bus"],
        cwd=service.directory,
        env=service.environment(TERM="xterm"),
        stdin=end_of_shell,
        stdout=end_of_shell,
        stderr=end_of_shell,
        start_new_session=True,
    )
    output = b""

    def read_until(*expected):
        nonlocal output
        while not any(text in output for text in expected):
            assert select.select([terminal], [], [], 15)[0], output
            output += os.read(terminal, 65536)
            if b"\x1b[6n" in output:
                # The shell asks where the cursor is
                output = output.replace(b"\x1b[6n", b"")
                os.write(terminal, b"\x1b[1;1R")

    try:
        read_until(b">>> ", b"requires bpython")
        if b"requires bpython" not in output:
            os.write(terminal, b"print('result', bus.my.shop.add(a=1, b=2))\r")
            read_until(b"result 3")
    finally:
        shell.kill()
        shell.wait()


@pytest.mark.fixed_after_1_3_0a6
def test_inspect_with_invalid_query(service, events):
    result = inspect(service, "--json-path=order_id[(=1")
    assert result.returncode == 1
    assert "Invalid json query" in result.stderr
    assert "Traceback" not in result.stderr
