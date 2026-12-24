"""The ways to say where Redis is, and how to connect to it"""

import subprocess
import tempfile
from pathlib import Path

import pytest
import redis

from harness import RedisServer, Service, free_port, wait_for
from test_events import LISTENER, STREAM


def fire(service, url, **connection_parameters):
    """Send an event, with every transport configured like this"""
    config = service.config()
    apis = config["apis"]["default"]
    for transport in (*apis.values(), config["bus"]["schema"]["transport"]):
        transport["redis"]["url"] = url
        transport["redis"]["connection_parameters"] = connection_parameters
    return service.run_client(
        "result = attempt(bus.my.shop.order_placed.fire, order_id=1)", config=config
    )


def databases_with_events(client):
    port = client.connection_pool.connection_kwargs["port"]
    databases = [int(name[2:]) for name in client.info("keyspace")]
    return [db for db in databases if redis.Redis(port=port, db=db).exists(STREAM)]


@pytest.mark.parametrize(
    "suffix,parameters,database",
    [
        ("", {}, 0),
        ("/", {}, 0),
        ("/3", {}, 3),
        ("?db=3", {}, 3),
        ("", {"db": 3}, 3),
        ("/4", {"db": 3}, 4),
        ("/3?timeout=5", {}, 3),
        ("/3", {"minsize": 1, "maxsize": 5, "timeout": 5}, 3),
    ],
)
def test_database(service, redis_server, redis_client, suffix, parameters, database):
    url = f"redis://127.0.0.1:{redis_server.port}{suffix}"
    assert fire(service, url, **parameters) == "ok"
    assert databases_with_events(redis_client) == [database]


@pytest.mark.parametrize(
    "url,parameters",
    [
        ("redis://:se%cr@127.0.0.1:{port}/0", {}),
        ("redis://someone:se%cr@127.0.0.1:{port}/0", {}),
        ("redis://127.0.0.1:{port}/0?password=se%25cr", {}),
        ("redis://127.0.0.1:{port}/0", {"password": "se%cr"}),
        ("redis://:se%cr@127.0.0.1:{port}/0", {"password": "other"}),
    ],
)
def test_password(service, redis_server, redis_client, url, parameters):
    """A user name is ignored. The password in the URL has priority, and is not decoded."""
    redis_client.config_set("requirepass", "se%cr")
    redis_client.connection_pool.connection_kwargs["password"] = "se%cr"
    assert fire(service, url.format(port=redis_server.port), **parameters) == "ok"


@pytest.mark.parametrize("url", ["unix://{path}", "unix://{path}?db=3", "{path}"])
def test_unix_socket(tmp_path, url):
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:  # The path must be short
        path = Path(directory) / "redis"
        server = RedisServer(tmp_path / "redis", "--unixsocket", str(path))
        server.start()
        (tmp_path / "service").mkdir()
        service = Service(tmp_path / "service", server)
        try:
            assert fire(service, url.format(path=path)) == "ok"
            assert databases_with_events(server.client) == [3 if "db" in url else 0]
        finally:
            service.stop()
            server.stop()


@pytest.fixture
def tls_port(redis_client, tmp_path):
    """Let Redis listen for TLS connections, with a certificate for the name localhost"""
    if redis_client.info()["redis_version"].startswith("5."):
        pytest.skip("Redis 5 has no TLS")
    subprocess.run(
        [
            *("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2"),
            *("-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost"),
            *("-keyout", str(tmp_path / "key"), "-out", str(tmp_path / "certificate")),
        ],
        check=True,
        capture_output=True,
    )
    port = free_port()
    redis_client.config_set("tls-key-file", str(tmp_path / "key"))
    redis_client.config_set("tls-cert-file", str(tmp_path / "certificate"))
    redis_client.config_set("tls-ca-cert-file", str(tmp_path / "certificate"))
    redis_client.config_set("tls-auth-clients", "no")
    redis_client.config_set("tls-port", port)
    return port


@pytest.mark.parametrize(
    "url,parameters",
    [
        ("rediss://localhost:{port}/0", {}),
        ("redis://localhost:{port}/0?ssl=true", {}),
        ("redis://localhost:{port}/0", {"ssl": True}),
    ],
)
def test_tls(service, tls_port, redis_client, tmp_path, monkeypatch, url, parameters):
    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "certificate"))
    assert fire(service, url.format(port=tls_port), **parameters) == "ok"
    assert databases_with_events(redis_client) == [0]


def test_tls_with_unknown_certificate(service, tls_port, redis_client):
    assert fire(service, f"rediss://localhost:{tls_port}/0") == "SSLCertVerificationError"
    assert databases_with_events(redis_client) == []


def test_tls_with_certificate_for_another_name(
    service, tls_port, redis_client, tmp_path, monkeypatch
):
    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "certificate"))
    assert fire(service, f"rediss://127.0.0.1:{tls_port}/0") == "SSLCertVerificationError"
    assert databases_with_events(redis_client) == []


def test_name_which_does_not_exist(service):
    assert fire(service, "redis://redis.invalid:6379/0") == "gaierror"


@pytest.mark.fixed_after_1_3_0a6
def test_password_is_not_shown(service, redis_server, redis_client, wait_until_listening):
    """Not even in debug messages, while connections fail"""
    redis_client.config_set("requirepass", "hidden-word")
    redis_client.connection_pool.connection_kwargs["password"] = "hidden-word"
    redis_client.connection_pool.reset()
    service.redis_url = f"redis://user:hidden-word@127.0.0.1:{redis_server.port}/0"
    worker = service.start_worker(LISTENER, "--log-level=debug")
    wait_until_listening(events=1, rpcs=1)
    redis_server.drop_connections()
    wait_for(lambda: "connection lost while consuming events" in worker.output)
    redis_server.stop()
    wait_for(lambda: "connection refused while consuming events" in worker.output)
    assert f"redis://127.0.0.1:{redis_server.port}/0" in worker.output
    assert "hidden-word" not in worker.output

    client = service.start_client("bus.my.shop.order_placed.fire(order_id=1)")
    assert client.wait() == 1
    assert "hidden-word" not in client.output


@pytest.mark.fixed_after_1_3_0a6
@pytest.mark.parametrize(
    "url,option,error",
    [
        ("redis://:hidden-word@127.0.0.1/0", {"batch_sizee": 1}, "event_transport"),
        ("redis://:hidden-word/x@127.0.0.1/0", {}, "Invalid Redis URL"),
        ("redis://:123/hidden-word@127.0.0.1/0", {}, "Invalid Redis URL"),
        ("redis://127.0.0.1/0?password=hidden-word", {"batch_size": "x"}, "event_transport"),
    ],
)
def test_password_is_not_shown_in_errors(service, url, option, error):
    service.redis_url = url
    worker = service.start_worker(LISTENER, config=service.config(**option))
    assert worker.wait() == 1
    assert error in worker.output
    assert "hidden-word" not in worker.output
