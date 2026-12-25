"""Workers and clients which ask Redis Sentinel for the address of the primary"""

import json
import socket

import pytest

from harness import RedisServer, Sentinel, free_port, wait_for
from test_events import LISTENER, SLOW_LISTENER, STREAM, fire, order_ids
from test_lost_connections import FIRE_WHILE_DOWN, config_with_retries

pytestmark = pytest.mark.fixed_after_1_3_0a6

PASSWORD = "hidden-word"


class Group:
    """A primary, two replicas, and three Sentinels. All ask for a password, except Sentinel."""

    def __init__(self, directory):
        options = ("--requirepass", PASSWORD, "--masterauth", PASSWORD)
        self.primary = RedisServer(
            directory / "primary", *options, "--repl-diskless-sync-delay", "0"
        )
        options += ("--replicaof", "127.0.0.1", str(self.primary.port))
        self.replicas = [RedisServer(directory / f"replica-{i}", *options) for i in range(2)]
        for server in (self.primary, *self.replicas):
            server.client.connection_pool.connection_kwargs["password"] = PASSWORD
        self.sentinels = [
            Sentinel(directory / f"sentinel-{i}", self.primary, quorum=2, password=PASSWORD)
            for i in range(3)
        ]

    def start(self):
        for server in (self.primary, *self.replicas):
            server.start()
        # Only now, as Sentinel looks for replicas once at its start, and then every 10 seconds.
        # It could also choose a replica which is still empty.
        self.wait_until_copied()
        for sentinel in self.sentinels:
            sentinel.start()
        wait_for(self.is_ready, timeout=30, message="Sentinel to find the replicas")

    def is_ready(self):
        return all(s.knows(replicas=2, sentinels=2) for s in self.sentinels)

    def stop(self):
        for server in (*self.sentinels, *self.replicas, self.primary):
            server.stop()

    def url(self, ports=(), primary="main"):
        hosts = ",".join(f"127.0.0.1:{p}" for p in ports or [s.port for s in self.sentinels])
        return f"redis+sentinel://:{PASSWORD}@{hosts}/0?primary={primary}"

    def wait_until_copied(self):
        def is_copied():
            states = [s.client.info("replication") for s in (self.primary, *self.replicas)]
            return len({s["master_repl_offset"] for s in states}) == 1 and all(
                s["master_link_status"] == "up" for s in states[1:]
            )

        wait_for(is_copied)

    def wait_until_failed_over(self) -> RedisServer:
        """Wait until all Sentinels name the same new primary, and return it"""

        def new_primary():
            ports = {s.primary_port() for s in self.sentinels if s.process}
            return [r for r in self.replicas if ports == {r.port}]

        # If the Sentinels do not agree at once, they try again after 10 seconds
        return wait_for(new_primary, timeout=40, message="the failover")[0]


@pytest.fixture
def group(tmp_path):
    group = Group(tmp_path)
    try:
        group.start()
        yield group
    finally:
        group.stop()


@pytest.fixture
def service(service, group):
    service.redis_url = group.url()
    return service


def wait_until_listening(server, events=1):
    wait_for(lambda: server.blocked_on("xreadgroup") >= events, timeout=30, message="a listener")


def test_worker_and_client(service, group):
    service.start_worker(LISTENER)
    wait_until_listening(group.primary)
    result = service.run_client("result = bus.my.shop.add(a=1, b=2)\n" + fire(1))
    assert result == 3
    assert order_ids(service.wait_for_records("handled")) == [1]
    assert group.primary.client.xlen(STREAM) >= 1


def test_primary_dies(service, group):
    """The worker goes on with the replica, and gets the events which are sent there"""
    worker = service.start_worker(LISTENER)
    wait_until_listening(group.primary)
    service.run_client(fire(1))
    service.wait_for_records("handled")
    group.wait_until_copied()

    group.primary.stop()
    wait_until_listening(group.wait_until_failed_over())
    service.run_client(fire(2))
    wait_for(lambda: order_ids(service.records("handled")) == [1, 2], timeout=20)
    assert service.run_client("result = bus.my.shop.add(a=1, b=2)") == 3
    assert worker.is_running()
    assert PASSWORD not in worker.output


def test_primary_and_one_sentinel_die(service, group):
    """As when the machine which both are on is gone"""
    service.start_worker(LISTENER)
    wait_until_listening(group.primary)
    group.wait_until_copied()
    group.sentinels[0].stop()
    group.primary.stop()
    wait_until_listening(group.wait_until_failed_over())
    service.run_client(fire(1))
    assert order_ids(service.wait_for_records("handled")) == [1]


def test_failover_while_both_are_up(service, group):
    """The former primary goes on as a replica. The event in hand is acknowledged at the new one."""
    worker = service.start_worker(SLOW_LISTENER)
    wait_until_listening(group.primary)
    service.run_client(fire(1))
    service.wait_for_records("started")
    group.wait_until_copied()
    group.sentinels[0].fail_over()
    new_primary = group.wait_until_failed_over()
    service.release(1)
    service.wait_for_records("handled")
    service.run_client(fire(2))
    service.release(2)
    wait_for(lambda: 2 in order_ids(service.records("handled")), timeout=20)
    assert worker.is_running()
    former = group.primary.client.info("replication")
    assert (former["role"], former["master_port"]) == ("slave", new_primary.port)


def test_client_goes_on_after_failover(service, group):
    """Only the first attempt may fail"""
    client = service.start_client("""
        bus.my.shop.order_placed.fire(order_id=1)
        record("fired")
        wait_until_released("failover")
        attempt(bus.my.shop.order_placed.fire, order_id=2)
        result = attempt(bus.my.shop.order_placed.fire, order_id=3)
        """)
    service.wait_for_records("fired")
    group.wait_until_copied()
    group.primary.stop()
    new_primary = group.wait_until_failed_over()
    service.release("failover")
    assert client.result() == "ok"
    assert new_primary.client.xlen(STREAM) >= 2


def test_event_is_sent_after_the_failover(service, group):
    """With the option for it, the caller waits for the new primary and gets no error"""
    service.start_worker(LISTENER, config=config_with_retries(service, timeout=40))
    wait_until_listening(group.primary)
    client = service.start_client(FIRE_WHILE_DOWN)
    service.wait_for_records("handled")
    group.wait_until_copied()
    group.primary.stop()
    service.release("down")
    assert client.result(timeout=60)[0] == "ok"
    wait_for(lambda: order_ids(service.records("handled")) == [1, 2], timeout=20)


def test_former_primary_comes_back(service, group):
    """It starts as a primary, until Sentinel tells it otherwise. Nobody may use it by then."""
    service.start_worker(LISTENER)
    wait_until_listening(group.primary)
    group.wait_until_copied()
    group.primary.stop()
    wait_until_listening(group.wait_until_failed_over())
    group.primary.start()
    for order_id in range(1, 4):
        service.run_client(fire(order_id))
    wait_for(lambda: order_ids(service.records("handled")) == [1, 2, 3], timeout=20)


def test_no_event_is_missed_in_a_failover(service, group):
    """Each event which was accepted, and copied to the new primary in time, is handled"""
    worker = service.start_worker(LISTENER)
    wait_until_listening(group.primary)
    client = service.start_client("""
        result, order_id = [], 0
        while not is_released("enough"):
            order_id += 1
            if attempt(bus.my.shop.order_placed.fire, order_id=order_id) == "ok":
                result.append(order_id)
                record("accepted")
            time.sleep(0.005)
        """)
    service.wait_for_records("accepted", count=100)
    group.primary.stop()
    new_primary = group.wait_until_failed_over()
    count = len(service.records("accepted"))
    service.wait_for_records("accepted", count=count + 100, timeout=30)
    service.release("enough")
    accepted = set(client.result())
    stored = {
        json.loads(fields[b":order_id"])
        for _, fields in new_primary.client.xrange(STREAM)
        if b":order_id" in fields
    }
    wait_for(
        lambda: accepted & stored <= set(order_ids(service.records("handled"))),
        timeout=30,
        message="all events to be handled",
    )
    assert len(accepted & stored) >= 150
    assert worker.is_running()


def attempt_to_fire(service):
    return service.run_client("result = attempt(bus.my.shop.order_placed.fire, order_id=1)")


def test_sentinel_which_names_a_replica(service, group, tmp_path):
    """Nothing is read from a replica, as it may be behind"""
    alone = Sentinel(tmp_path / "wrong", group.replicas[0], quorum=1, password=PASSWORD)
    # It would find the primary through its replica in the end, but not within the first seconds
    alone.start()
    try:
        service.redis_url = group.url([alone.port])
        client = service.start_client("""
            try:
                bus.my.shop.order_placed.fire(order_id=1)
            except Exception as e:
                result = str(e)
            """)
        assert "but it is a replica" in client.result()
    finally:
        alone.stop()


def test_primary_and_its_sentinel_are_cut_off(service, group, tmp_path):
    """They do not know that there is a new primary, but the former one refuses to write"""
    former = RedisServer(tmp_path / "former", "--requirepass", PASSWORD)
    former.client.connection_pool.connection_kwargs["password"] = PASSWORD
    cut_off = Sentinel(tmp_path / "cut-off", former, quorum=1, password=PASSWORD)
    try:
        former.start()
        cut_off.start()
        service.redis_url = group.url([cut_off.port, group.sentinels[0].port])
        worker = service.start_worker(LISTENER)
        wait_until_listening(former)
        client = service.start_client("""
            bus.my.shop.order_placed.fire(order_id=1)
            record("fired")
            wait_until_released("cut off")
            result = [attempt(bus.my.shop.order_placed.fire, order_id=i) for i in (2, 3)]
            """)
        service.wait_for_records("handled")

        former.client.config_set("min-replicas-to-write", 1)
        # Ends the wait for new events, so that the worker has to ask again
        former.client.client_kill_filter(_type="normal")
        wait_until_listening(group.primary)
        service.release("cut off")
        assert client.result() == ["NoReplicasError", "ok"]
        wait_for(lambda: order_ids(service.records("handled")) == [1, 3])
        assert worker.is_running()
    finally:
        cut_off.stop()
        former.stop()


def test_some_sentinels_are_down(service, group):
    service.redis_url = group.url([free_port(), group.sentinels[1].port])
    assert attempt_to_fire(service) == "ok"


def test_sentinel_which_never_answers(service, group):
    with socket.create_server(("127.0.0.1", 0)) as silent:
        service.redis_url = group.url([silent.getsockname()[1], group.sentinels[1].port])
        assert attempt_to_fire(service) == "ok"


@pytest.mark.parametrize("what", ["name", "address"])
def test_no_sentinel_knows_the_primary(service, group, what):
    """The error says what was asked, and never holds the password"""
    port = free_port()
    service.redis_url = group.url([port]) if what == "address" else group.url(primary="other")
    client = service.start_client("""
        try:
            bus.my.shop.order_placed.fire(order_id=1)
        except Exception as e:
            result = str(e)
        """)
    message = client.result()
    assert "No Sentinel gave the address of the primary" in message
    assert ("does not know this name" if what == "name" else f"127.0.0.1:{port} failed") in message
    assert PASSWORD not in json.dumps(message) + client.output
