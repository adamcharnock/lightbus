import asyncio

import pytest

from lightbus.utilities.worker_tasks import WorkerTask, take_what_arrives

pytestmark = pytest.mark.unit


async def cancel_while_something_arrives(cancel, make_task):
    """Consume messages from a queue, and cancel that in the moment in which one arrives"""
    queue = asyncio.Queue()
    taken = []

    async def consume():
        while True:
            taken.append(await take_what_arrives(queue.get()))
            await asyncio.sleep(0)

    task = make_task(consume())
    await asyncio.sleep(0.01)
    queue.put_nowait("message")
    await asyncio.wait_for(cancel(task), timeout=2)
    return taken


@pytest.mark.asyncio
async def test_worker_takes_what_arrives():
    taken = await cancel_while_something_arrives(lambda task: task.stop(), WorkerTask)
    assert taken == ["message"]


@pytest.mark.asyncio
async def test_other_tasks_are_cancelled_as_usual():
    async def cancel(task):
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    taken = await cancel_while_something_arrives(cancel, asyncio.ensure_future)
    assert taken == []
