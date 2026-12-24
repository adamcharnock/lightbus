"""Tasks which can be stopped without cutting off what has to be completed"""

import asyncio
import weakref
from contextlib import contextmanager
from enum import Enum
from typing import Awaitable, Callable, Coroutine, Optional

# In seconds, for an answer which is on its way when the worker is told to stop
TIME_TO_ARRIVE = 0.2


class Phase(Enum):
    # For a message, for a connection, or for the time of the next run
    WAITING = "waiting"
    # An async function of the user, which has to deal with an interruption
    USER_CODE = "user_code"
    # Something which cannot be interrupted, or must not be
    FINISHING = "finishing"


class WorkerTask:
    """A task which a worker runs until it is told to stop

    Python 3.9 to 3.11 can lose a cancellation, and the code of the user can catch it. So the task
    is not only cancelled, but also has to ask `is_stopping()` before it starts something new.
    """

    def __init__(self, coroutine: Coroutine, on_unexpected_end: Optional[Callable] = None):
        self.is_stopping = False
        self.is_interrupted = False
        self.phase = Phase.WAITING
        self.on_unexpected_end = on_unexpected_end
        self.task = asyncio.ensure_future(coroutine)
        self.task.add_done_callback(self._on_end)
        _worker_tasks[self.task] = self

    def get_loop(self) -> asyncio.AbstractEventLoop:
        return self.task.get_loop()

    async def stop(self):
        """Interrupt the task as soon as that is possible, and wait for its end"""
        self.is_stopping = True
        while not self.task.done() and self.task is not asyncio.current_task():
            if self.phase == Phase.WAITING or (
                # Only once, because the user may have something to clean up
                self.phase == Phase.USER_CODE
                and not self.is_interrupted
            ):
                self.is_interrupted = True
                self.task.cancel()
            await asyncio.wait({self.task}, timeout=0.5)

    def _on_end(self, task: asyncio.Task):
        failed = not task.cancelled() and task.exception()
        if self.on_unexpected_end and not failed and not self.is_stopping:
            self.on_unexpected_end()


_worker_tasks: "weakref.WeakKeyDictionary[asyncio.Task, WorkerTask]" = weakref.WeakKeyDictionary()


def _current() -> Optional[WorkerTask]:
    return _worker_tasks.get(asyncio.current_task())


def is_stopping() -> bool:
    """Has the current task been told to stop?"""
    worker_task = _current()
    return bool(worker_task and worker_task.is_stopping)


def is_interrupted() -> bool:
    """Has the current task been interrupted? The code of the user may have hidden that."""
    worker_task = _current()
    return bool(worker_task and worker_task.is_interrupted)


@contextmanager
def _phase(phase: Phase):
    worker_task = _current()
    if not worker_task or worker_task.phase == Phase.FINISHING:
        yield
        return

    former_phase, worker_task.phase = worker_task.phase, phase
    try:
        yield
    finally:
        worker_task.phase = former_phase


def finish_before_stop():
    """The current task is not interrupted within this context"""
    return _phase(Phase.FINISHING)


async def take_what_arrives(answer: Awaitable):
    """Wait for something which would be lost if the worker stopped while it is on its way

    Then it is still returned. The worker task knows that it has to stop, although it was not
    cancelled. Any other task would not know, so it is cancelled as usual.
    """
    task = asyncio.ensure_future(answer)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        if is_stopping():
            await asyncio.wait({task}, timeout=TIME_TO_ARRIVE)
        if not task.done():
            task.cancel()
            await asyncio.wait({task})
        if task.cancelled() or task.exception() or not task.result() or not is_stopping():
            raise
        # It still counts as the work in hand, which can be interrupted later
        _current().is_interrupted = False
        return task.result()


def interrupt_once():
    """For async functions of the user"""
    return _phase(Phase.USER_CODE)
