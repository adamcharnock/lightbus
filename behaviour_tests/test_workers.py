"""Hooks, scheduled tasks and features of a worker"""

import pytest

from harness import wait_for
from test_events import LISTENER, fire, order_ids

TASKS = """
bus = lightbus.create()
bus.client.register_api(ShopApi())

@bus.client.on_start()
def on_start(**kwargs):
    bus.my.shop.order_placed.listen(handle, listener_name="handle")

def handle(event, order_id):
    record("handled")

@bus.client.every(milliseconds=50)
def task():
    record("task")
"""


def test_hooks(service, wait_until_listening):
    worker = service.start_worker("""
        bus = lightbus.create()
        bus.client.register_api(ShopApi())

        def add_hook(name):
            async def hook(client, **kwargs):
                record(name, kwargs=sorted(kwargs))
            getattr(bus.client, name)()(hook)

        for name in ["on_start", "before_worker_start", "after_worker_stopped", "on_stop",
                     "before_rpc_call", "after_rpc_call", "before_rpc_execution",
                     "after_rpc_execution", "before_event_sent", "after_event_sent",
                     "before_event_execution", "after_event_execution"]:
            add_hook(name)

        @bus.client.on_start()
        def on_start(client):
            bus.my.shop.order_placed.listen(handle, listener_name="handle")

        async def handle(event, order_id):
            await bus.my.shop.add.call_async(a=1, b=2)
            await bus.my.shop.order_shipped.fire_async(order_id=1)
            record("handled")
        """)
    wait_until_listening(events=1, rpcs=1)
    service.run_client(fire(1))
    service.wait_for_records("after_event_execution")
    assert worker.stop() == 0
    records = [r for r in service.records() if r["what"] not in ("add", "handled")]
    assert [(r["what"], r["kwargs"]) for r in records] == [
        ("on_start", []),
        ("before_worker_start", []),
        ("before_event_execution", ["event_message"]),
        ("before_rpc_call", ["rpc_message"]),
        ("before_rpc_execution", ["rpc_message"]),
        ("after_rpc_execution", ["result_message", "rpc_message"]),
        ("after_rpc_call", ["result_message", "rpc_message"]),
        ("before_event_sent", ["event_message"]),
        ("after_event_sent", ["event_message"]),
        ("after_event_execution", ["event_message"]),
        ("after_worker_stopped", []),
        ("on_stop", []),
    ]


@pytest.mark.parametrize("define", ["def", "async def"])
def test_every(service, define):
    """Runs are spaced by the interval, less the time taken. The first comes after an interval."""
    service.start_worker(f"""
        import time
        bus = lightbus.create()
        started = time.time()

        @bus.client.every(milliseconds=300)
        {define} later():
            record("later", since_start=time.time() - started)

        @bus.client.every(hours=1, also_run_immediately=True)
        {define} at_once():
            record("at_once")
        """)
    runs = service.wait_for_records("later", 4)
    assert runs[0]["since_start"] >= 0.3
    gaps = [b["time"] - a["time"] for a, b in zip(runs, runs[1:])]
    assert all(gap > 0.25 for gap in gaps), gaps
    assert len(service.records("at_once")) == 1


def test_schedule(service):
    service.start_worker("""
        import schedule
        bus = lightbus.create()

        @bus.client.schedule(schedule.every(1).seconds, also_run_immediately=True)
        def task():
            record("task")
        """)
    runs = service.wait_for_records("task", 3)
    assert runs[2]["time"] - runs[1]["time"] > 0.9


def test_background_task(service):
    service.start_worker("""
        bus = lightbus.create()

        async def background():
            while True:
                record("background")
                await asyncio.sleep(0.05)

        bus.client.add_background_task(background())
        """)
    service.wait_for_records("background", 3)


@pytest.mark.parametrize("define", ["def", "async def"])
def test_error_in_task_stops_the_worker(service, define):
    worker = service.start_worker(f"""
        bus = lightbus.create()

        @bus.client.every(milliseconds=50)
        {define} task():
            raise ValueError("Something is wrong")
        """)
    assert worker.wait() == 1
    assert "ValueError: Something is wrong" in worker.output


@pytest.mark.parametrize(
    "arguments,env,events,rpcs,tasks",
    [
        ([], {}, 1, 1, True),
        (["--only=events"], {}, 1, 0, False),
        (["--only", "events,rpcs"], {}, 1, 1, False),
        (["--skip=events"], {}, 0, 1, True),
        (["--skip", "rpcs,tasks"], {}, 1, 0, False),
        ([], {"LIGHTBUS_FEATURES": "tasks"}, 0, 0, True),
    ],
)
def test_features(service, redis_client, wait_until_listening, arguments, env, events, rpcs, tasks):
    worker = service.start_worker(TASKS, *arguments, env=env)
    wait_for(lambda: "on_start hooks was successful" in worker.output)
    if tasks:
        service.wait_for_records("task", 2)
    wait_until_listening(events=events, rpcs=rpcs)
    assert bool(service.records("task")) == tasks
    assert f"Enabled features ({bool(events) + bool(rpcs) + tasks})" in worker.output


@pytest.mark.fixed_after_1_3_0a6
@pytest.mark.parametrize("arguments,events", [([], 0), (["--only=events"], 1)])
def test_features_given_to_create(service, wait_until_listening, arguments, events):
    """They count, unless the command line says otherwise"""
    bus_module = TASKS.replace("lightbus.create()", "lightbus.create(features=['rpcs'])")
    worker = service.start_worker(bus_module, *arguments)
    wait_for(lambda: "on_start hooks was successful" in worker.output)
    wait_until_listening(events=events, rpcs=1 - events)
    assert "Enabled features (1)" in worker.output
    assert not service.records("task")


def test_names_from_arguments_environment_and_configuration(
    service, redis_client, wait_until_listening
):
    """Arguments win over the configuration, which wins over the environment"""
    config = service.config()
    named = {**config, "service_name": "from_config", "process_name": "from_config"}

    def names():
        [group] = redis_client.xinfo_groups("my.shop.*:stream")
        [consumer] = redis_client.xinfo_consumers("my.shop.*:stream", group["name"])
        redis_client.flushall()
        return group["name"].decode(), consumer["name"].decode()

    env = {"LIGHTBUS_SERVICE_NAME": "from_env", "LIGHTBUS_PROCESS_NAME": "from_env"}
    arguments = ["--service-name=from_args", "--process-name=from_args"]
    for expected, args, configuration in [
        ("from_env", [], config),
        ("from_config", [], named),
        ("from_args", arguments, named),
    ]:
        worker = service.start_worker(LISTENER, *args, config=configuration, env=env)
        wait_until_listening(events=1, rpcs=1)
        worker.kill()
        assert names() == (f"{expected}-handle", expected)


@pytest.mark.fixed_after_1_3_0a6
def test_names_with_configuration_in_code(service, redis_client, wait_until_listening):
    """The names are used, however create() gets its configuration"""
    service.start_worker(f"""
bus = lightbus.create({service.config()}, service_name="from_code", process_name="from_code")

@bus.client.on_start()
def on_start(**kwargs):
    bus.my.shop.order_placed.listen(lambda event, order_id: None, listener_name="handle")
""")
    wait_until_listening(events=1)
    [group] = redis_client.xinfo_groups("my.shop.*:stream")
    [consumer] = redis_client.xinfo_consumers("my.shop.*:stream", group["name"])
    assert (group["name"], consumer["name"]) == (b"from_code-handle", b"from_code")


def test_names_with_placeholders(service):
    result = service.run_client("""
        import os, socket
        from lightbus.config import Config
        names = "{hostname} {pid} {random4} {random8} {random16}"
        config = Config.load_dict({"service_name": "a", "process_name": names})
        hostname, pid, *randoms = config.process_name.split(" ")
        result = [hostname == socket.gethostname().lower(), pid == str(os.getpid())]
        result += [len(r) for r in randoms]
        """)
    assert result == [True, True, 4, 8, 16]


def test_worker_without_apis_serves_no_rpcs(service, wait_until_listening):
    """The listener's API needs to be known neither to the worker nor to the bus"""
    worker = service.start_worker(LISTENER.replace("bus.client.register_api(ShopApi())\n", ""))
    wait_until_listening(events=1)
    service.run_client(fire(1))
    assert order_ids(service.wait_for_records("handled")) == [1]
    assert worker.is_running()


def test_client_class_with_its_own_run_forever(service, wait_until_listening):
    service.start_worker("""
class Client(lightbus.BusClient):
    def run_forever(self):
        record("run_forever")
        return super().run_forever()

bus = lightbus.create(client_class=Client)
bus.client.register_api(ShopApi())
""")
    wait_until_listening(rpcs=1)
    assert service.records("run_forever")


@pytest.mark.fixed_after_1_3_0a6
def test_two_buses_with_the_same_configuration(service):
    result = service.run_client("""
        from lightbus.config import Config

        config = Config.load_dict({})
        buses = [lightbus.create(config=config, service_name=name) for name in ("one", "two")]
        result = [bus.client.config.service_name for bus in buses]
        """)
    assert result == ["one", "two"]
