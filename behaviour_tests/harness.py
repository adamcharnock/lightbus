"""Runs Redis servers, Lightbus workers and Lightbus clients as real processes

Nothing here imports Lightbus. The versions under test are chosen by these variables,
which may differ from each other in order to test two versions side by side:

    LIGHTBUS_WORKER_PYTHON   Python of the environment used for workers and commands
    LIGHTBUS_CLIENT_PYTHON   Python of the environment used for clients
    REDIS_SERVER             The redis-server program to run
"""

import json
import os
import random
import shutil
import socket
import subprocess
import sys
import textwrap
import time
from pathlib import Path
from signal import SIGTERM, SIGUSR1, SIGUSR2

import pytest
import redis

HERE = Path(__file__).parent
WORKER_PYTHON = os.environ.get("LIGHTBUS_WORKER_PYTHON", sys.executable)
CLIENT_PYTHON = os.environ.get("LIGHTBUS_CLIENT_PYTHON", sys.executable)
REDIS_SERVER = os.environ.get("REDIS_SERVER", "redis-server")


# Seen with 1.3.0a6: Decimal and similar types are taken for classes of the user
def wait_for(condition, *, timeout=10, message="condition"):
    """Wait until condition() returns something true, and return it"""
    deadline = time.monotonic() + timeout
    while True:
        value = condition()
        if value:
            return value
        if time.monotonic() > deadline:
            raise AssertionError(f"Timed out after {timeout}s waiting for {message}")
        time.sleep(0.01)


_ports_given = set()


def free_port():
    """A port which nobody listens on, and which this function has not returned before

    Its server may only start later. So this stays below the ports which the system gives to
    outgoing connections, and each process of pytest-xdist takes from a range of its own.
    """
    worker = int(os.environ.get("PYTEST_XDIST_WORKER", "gw0")[2:]) % 20
    while True:
        port = random.randrange(10_000 + worker * 1000, 11_000 + worker * 1000)
        with socket.socket() as s:
            if port not in _ports_given and s.connect_ex(("127.0.0.1", port)) != 0:
                _ports_given.add(port)
                return port


class RedisServer:
    """A Redis server which belongs to a single test, and keeps its data across restarts"""

    def __init__(self, directory: Path, *options: str):
        self.directory = directory
        self.directory.mkdir()
        self.options = options
        self.port = free_port()
        self.url = f"redis://127.0.0.1:{self.port}/0"
        self.process = None
        # A new connection for each command, so the test never holds a dead connection
        self.client = redis.Redis(port=self.port, socket_timeout=5)

    def start(self):
        self.process = subprocess.Popen(
            [
                *(REDIS_SERVER, "--port", str(self.port), "--bind", "127.0.0.1"),
                *("--dir", str(self.directory), "--save", ""),
                *("--appendonly", "yes", "--appendfsync", "always"),
                *self.options,
            ],
            stdout=open(self.directory / "log", "a"),
            stderr=subprocess.STDOUT,
            env={**os.environ, "LC_ALL": "C"},
        )
        wait_for(self.is_up, message="Redis to start")

    def is_up(self):
        assert self.process.poll() is None, (self.directory / "log").read_text()
        try:
            return self.client.ping()
        except redis.RedisError:
            return False

    def stop(self):
        """Stop at once, as in a crash. Written data survives."""
        if self.process:
            self.process.kill()
            self.process.wait()
            self.process = None
        self.client.connection_pool.disconnect()

    def delete_data(self):
        """While stopped: start empty next time, as a new server would"""
        assert self.process is None
        shutil.rmtree(self.directory / "appendonlydir", ignore_errors=True)
        (self.directory / "appendonly.aof").unlink(missing_ok=True)

    def drop_connections(self):
        """Close every connection except our own"""
        self.client.execute_command("CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes")

    def blocked_on(self, command):
        """How many connections are waiting for something to happen in this command?"""
        return sum(
            1 for c in self.client.client_list() if c["cmd"] == command and "b" in c["flags"]
        )


class Sentinel:
    """One of the servers which watch a primary, and replace it with its replica when it is gone"""

    def __init__(self, directory: Path, primary: RedisServer, quorum: int, password: str = ""):
        self.directory = directory
        self.directory.mkdir()
        self.port = free_port()
        self.client = redis.Redis(port=self.port, socket_timeout=5)
        self.process = None
        lines = [
            f"port {self.port}",
            "bind 127.0.0.1",
            f"dir {directory}",
            # A service can ask for the primary without a password, and may do nothing else
            "user default on nopass allchannels -@all +ping +auth +hello +client +role "
            "+info +publish +subscribe +psubscribe +sentinel|get-master-addr-by-name",
            "user admin on >admin ~* &* +@all",
            "sentinel sentinel-user admin",
            "sentinel sentinel-pass admin",
            f"sentinel monitor main 127.0.0.1 {primary.port} {quorum}",
            # Sentinel looks once a second. With less than that it replaces healthy servers.
            "sentinel down-after-milliseconds main 2000",
            "sentinel failover-timeout main 5000",
        ]
        if password:
            lines.append(f"sentinel auth-pass main {password}")
        (directory / "sentinel.conf").write_text("\n".join(lines) + "\n")

    def start(self):
        self.process = subprocess.Popen(
            [REDIS_SERVER, str(self.directory / "sentinel.conf"), "--sentinel"],
            stdout=open(self.directory / "log", "a"),
            stderr=subprocess.STDOUT,
            env={**os.environ, "LC_ALL": "C"},
        )
        wait_for(self.is_up, message="Sentinel to start")

    def is_up(self):
        assert self.process.poll() is None, (self.directory / "log").read_text()
        try:
            return self.client.ping()
        except redis.RedisError:
            return False

    def primary_port(self) -> int:
        """The port of the server which this Sentinel holds for the primary"""
        answer = self.client.execute_command("SENTINEL", "GET-MASTER-ADDR-BY-NAME", "main")
        return int(answer[1])

    def knows(self, replicas: int, sentinels: int) -> bool:
        """Has it found this many replicas and other Sentinels?"""
        admin = redis.Redis(port=self.port, username="admin", password="admin", socket_timeout=5)
        # Not sentinel_master(), as that fails with redis-py 7.0.1
        answer = admin.execute_command("SENTINEL", "MASTER", "main")
        admin.connection_pool.disconnect()
        # Newer versions of redis-py give a dict, older ones a list of names and values
        state = answer if isinstance(answer, dict) else dict(zip(answer[::2], answer[1::2]))
        return (
            int(state[b"num-slaves"]) >= replicas
            and int(state[b"num-other-sentinels"]) >= sentinels
        )

    def fail_over(self):
        """Swap the primary and its replica, while both are up"""
        admin = redis.Redis(port=self.port, username="admin", password="admin", socket_timeout=5)
        admin.execute_command("SENTINEL", "FAILOVER", "main")
        admin.connection_pool.disconnect()

    def stop(self):
        if self.process:
            self.process.kill()
            self.process.wait()
            self.process = None
        self.client.connection_pool.disconnect()


class Network:
    """Stands between the services and Redis, and can fail without telling anyone

    When it does, everything sent over the present connections disappears, in both directions,
    and no connection is closed. New connections work. That is what a service sees when a host
    or a firewall in between has died and another took its place.
    """

    def __init__(self, redis_server: RedisServer, directory: Path):
        self.port = free_port()
        self.url = f"redis://127.0.0.1:{self.port}/0"
        self.settings_file = directory / "network.json"
        self.set_up(redis_server)
        self.process = subprocess.Popen(
            [sys.executable, str(HERE / "network.py"), str(self.port), str(self.settings_file)],
            stdout=(directory / "network.log").open("w"),
            stderr=subprocess.STDOUT,
        )
        wait_for(self.is_up, message="network")

    def is_up(self):
        with socket.socket() as s:
            return s.connect_ex(("127.0.0.1", self.port)) == 0

    def set_up(self, redis_server: RedisServer, bytes_per_second=None, silent_at=None):
        """This is how new connections will work. The present ones stay as they are."""
        settings = dict(
            port=redis_server.port, bytes_per_second=bytes_per_second, silent_at=silent_at
        )
        self.settings_file.write_text(json.dumps(settings))

    def silence_connections(self):
        self.process.send_signal(SIGUSR1)

    def lose_answer_to_next_call(self):
        """Redis receives the next RPC call or event, but the sender only sees a closed connection"""
        self.process.send_signal(SIGUSR2)

    def stop(self):
        self.process.kill()
        self.process.wait()


class Service:
    """A directory holding the bus module and configuration of a small service"""

    def __init__(self, directory: Path, redis_server: RedisServer):
        self.directory = directory
        self.redis_server = redis_server
        self.redis_url = None  # If different from that of the server
        self.processes = []
        self.lightbus = str(Path(WORKER_PYTHON).parent / "lightbus")

    def config(self, **event_options) -> dict:
        """A configuration with short delays, which tests may change further"""

        def redis_transport(**options):
            return {"redis": {"url": self.redis_url or self.redis_server.url, **options}}

        return {
            "apis": {
                "default": {
                    "rpc_transport": redis_transport(consumption_restart_delay=1),
                    "result_transport": redis_transport(),
                    "event_transport": redis_transport(
                        consumption_restart_delay=1, **event_options
                    ),
                }
            },
            "bus": {"schema": {"transport": redis_transport()}},
        }

    def config_with_other_api_unreachable(self) -> dict:
        """The Redis of my.other is not there, while all else works"""
        config = self.config()
        nowhere = {"redis": {"url": "redis://127.0.0.1:1/0"}}
        transports = ("rpc_transport", "result_transport", "event_transport")
        config["apis"]["my.other"] = {name: nowhere for name in transports}
        return config

    def environment(self, **extra):
        inherited = {
            k: v for k, v in os.environ.items() if not k.startswith(("LIGHTBUS", "PYTHON"))
        }
        environment = {
            **inherited,
            "TEST_DIRECTORY": str(self.directory),
            "PYTHONPATH": str(HERE),
            "PYTHONUNBUFFERED": "1",
            "LIGHTBUS_CONFIG": str(self.directory / "lightbus.json"),
            "LIGHTBUS_SERVICE_NAME": "shop",
            **extra,
        }
        return {k: v for k, v in environment.items() if v is not None}

    def write(self, name, bus_module, config=None):
        """Write the bus module, and the configuration which all processes share"""
        prelude = "import asyncio\nimport lightbus\nfrom shop import *\n"
        (self.directory / f"{name}.py").write_text(prelude + textwrap.dedent(bus_module))
        config_path = self.directory / "lightbus.json"
        if config is not None or not config_path.exists():
            config_path.write_text(json.dumps(config or self.config()))

    def start_worker(
        self, bus_module, *arguments, module="bus", process_name="worker_1", config=None, env=None
    ) -> "Worker":
        """Run `lightbus run` with the given bus module"""
        self.write(module, bus_module, config)
        worker = Worker(
            [
                self.lightbus,
                *("run", "--bus", module, *arguments),
            ],
            log=self.directory / f"worker-{len(self.processes)}.log",
            cwd=self.directory,
            env=self.environment(**{"LIGHTBUS_PROCESS_NAME": process_name, **(env or {})}),
        )
        self.processes.append(worker)
        return worker

    def run_command(self, *arguments, input=None, env=None) -> subprocess.CompletedProcess:
        """Run any `lightbus` command until it ends"""
        return subprocess.run(
            [self.lightbus, *arguments],
            cwd=self.directory,
            env=self.environment(**(env or {})),
            input=input,
            text=True,
            capture_output=True,
            timeout=40,
        )

    def start_client(self, code, *, config=None, env=None) -> "Client":
        """Run code in a new process, which has a `bus`. It can set `result`."""
        self.write("client_bus", CLIENT_BUS, config)
        number = len(self.processes)
        script = self.directory / f"client_{number}.py"
        script.write_text(CLIENT_SCRIPT.format(code=textwrap.indent(textwrap.dedent(code), "    ")))
        client = Client(
            [CLIENT_PYTHON, str(script)],
            log=self.directory / f"client-{number}.log",
            cwd=self.directory,
            env=self.environment(**(env or {})),
        )
        self.processes.append(client)
        return client

    def run_client(self, code, **kwargs):
        """Run code as start_client() does, and return its result"""
        return self.start_client(code, **kwargs).result()

    def records(self, what=None):
        """What the processes told us with record()"""
        path = self.directory / "records"
        text = path.read_text() if path.exists() else ""
        # Leave out a last line which is still being written
        lines = text[: text.rfind("\n") + 1].splitlines()
        found = [json.loads(line) for line in lines]
        return [r for r in found if what in (None, r["what"])]

    def wait_for_records(self, what, count=1, timeout=10):
        try:
            return wait_for(
                lambda: len(r := self.records(what)) >= count and r,
                timeout=timeout,
                message=f"{count} x {what!r}",
            )
        except AssertionError as e:
            logs = "\n".join(p.log.read_text()[-3000:] for p in self.processes)
            raise AssertionError(f"{e}. Records: {self.records()}\n{logs}") from None

    def release(self, name):
        """Let wait_until_released(name) return"""
        (self.directory / f"release-{name}").touch()

    def stop(self):
        for process in self.processes:
            process.kill()


CLIENT_BUS = """
bus = lightbus.create()
bus.client.register_api(ShopApi())
"""

CLIENT_SCRIPT = """
from client_bus import *
from contextlib import suppress
import sys

from lightbus.exceptions import BusAlreadyClosed

if __name__ == "__main__":
    result = None
{code}
    print("RESULT" + json.dumps(result, default=repr))
    with suppress(BusAlreadyClosed):
        bus.client.close()
"""


class Worker:
    def __init__(self, command, *, log: Path, **kwargs):
        self.log = log
        self.process = subprocess.Popen(
            command, stdout=log.open("w"), stderr=subprocess.STDOUT, **kwargs
        )

    @property
    def output(self):
        return self.log.read_text()

    def is_running(self):
        return self.process.poll() is None

    def signal(self, signal=SIGTERM):
        self.process.send_signal(signal)

    def wait(self, timeout=10) -> int:
        """Wait for the worker to end by itself, and return its exit code"""
        try:
            return self.process.wait(timeout)
        except subprocess.TimeoutExpired:
            raise AssertionError(f"Worker still running after {timeout}s:\n{self.output}") from None

    def stop(self, signal=SIGTERM) -> int:
        self.signal(signal)
        return self.wait()

    def kill(self):
        """Stop at once, as in a crash"""
        self.process.kill()
        self.process.wait()


class Client(Worker):
    def result(self, timeout=30):
        exit_code = self.wait(timeout)
        assert exit_code == 0, self.output
        return json.loads(self.output.rsplit("RESULT", 1)[1].splitlines()[0])
