"""The API and helpers shared by the small services which the tests run"""

import json
import os
import threading
import time
from pathlib import Path

import lightbus

DIRECTORY = Path(os.environ["TEST_DIRECTORY"])


class ShopApi(lightbus.Api):
    order_placed = lightbus.Event(
        parameters=(
            lightbus.Parameter("order_id", int),
            lightbus.Parameter("note", str, default=""),
        )
    )
    order_shipped = lightbus.Event(parameters=("order_id",))

    class Meta:
        name = "my.shop"

    def add(self, a: int, b: int) -> int:
        record("add", a=a, b=b)
        return a + b

    async def add_async(self, a: int, b: int) -> int:
        return a + b

    def fail(self) -> str:
        raise ValueError("The shop is closed")

    def wait_for(self, name: str) -> str:
        """Finishes when the test calls release(name)"""
        record("wait_for", name=name)
        wait_until_released(name)
        return name


class OtherApi(lightbus.Api):
    """With the configuration of other_api_unreachable(), its Redis is not there"""

    happened = lightbus.Event(parameters=("n",))

    class Meta:
        name = "my.other"

    async def ping(self):
        return "pong"


def record(what, **details):
    """Tell the test that something happened"""
    line = json.dumps(
        {
            "what": what,
            "pid": os.getpid(),
            "thread": threading.current_thread().name,
            "time": time.time(),
            **details,
        }
    )
    with open(DIRECTORY / "records", "a", encoding="utf8") as f:
        f.write(line + "\n")


def is_released(name):
    return (DIRECTORY / f"release-{name}").exists()


def wait_until_released(name):
    while not is_released(name):
        time.sleep(0.01)


def attempt(function, **kwargs):
    """Call the function, and return "ok" or the name of the error"""
    try:
        function(**kwargs)
        return "ok"
    except Exception as e:
        return type(e).__name__
