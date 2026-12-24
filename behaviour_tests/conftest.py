import signal

import pytest

from harness import Network, RedisServer, Service, wait_for

# Processes which a shell starts in the background ignore Ctrl-C, and so do their children.
# Some tests stop a command with it.
signal.signal(signal.SIGINT, signal.default_int_handler)


@pytest.fixture
def redis_server(tmp_path):
    server = RedisServer(tmp_path / "redis")
    server.start()
    yield server
    server.stop()


@pytest.fixture
def redis_client(redis_server):
    return redis_server.client


@pytest.fixture
def service(tmp_path, redis_server):
    directory = tmp_path / "service"
    directory.mkdir()
    service = Service(directory, redis_server)
    yield service
    service.stop()


@pytest.fixture
def network(service, redis_server, tmp_path):
    """Put a network between the service and Redis, which can go silent"""
    network = Network(redis_server, tmp_path)
    service.redis_url = network.url
    yield network
    network.stop()


@pytest.fixture
def wait_until_listening(redis_server):
    """Wait until workers are waiting for this many event listeners and RPC consumers"""

    def wait(events=0, rpcs=0):
        wait_for(
            lambda: redis_server.blocked_on("xreadgroup") >= events
            and redis_server.blocked_on("blpop") >= rpcs,
            message=f"{events} event listeners and {rpcs} RPC consumers",
        )

    return wait
