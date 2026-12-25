import sys
import asyncio
import logging
import os
import threading
import weakref
from concurrent.futures.thread import ThreadPoolExecutor
from time import time
from typing import Awaitable, Coroutine, Optional, TYPE_CHECKING
import datetime

from lightbus.exceptions import CannotBlockHere, LightbusShutdownInProgress
from lightbus.utilities.worker_tasks import finish_before_stop, interrupt_once, is_stopping

if TYPE_CHECKING:
    # pylint: disable=unused-import,cyclic-import,cyclic-import
    from schedule import Job

logger = logging.getLogger(__name__)

PYTHON_VERSION = tuple(sys.version_info)


def block(coroutine: Coroutine, loop=None, *, timeout=None):
    """Call asynchronous code synchronously

    Note that this cannot be used inside an event loop.
    """
    loop = loop or get_event_loop()
    if loop.is_running():
        if hasattr(coroutine, "close"):
            coroutine.close()
        raise CannotBlockHere(
            "It appears you have tried to use a blocking API method "
            "from within an event loop. Unfortunately this is unsupported. "
            "Instead, use the async version of the method."
        )
    try:
        if timeout is None:
            val = loop.run_until_complete(coroutine)
        else:
            val = loop.run_until_complete(wait_for(coroutine, timeout=timeout))
    except Exception as e:
        # The intention here is to get sensible stack traces from exceptions within blocking calls
        raise e
    return val


async def wait_for(awaitable: Awaitable, timeout: Optional[float]):
    """As asyncio.wait_for(), but it also ends if it is cancelled just as the result arrives

    Before Python 3.12, asyncio.wait_for() returns the result then, and the cancellation is lost.
    """
    task = asyncio.ensure_future(awaitable)
    try:
        await asyncio.wait({task}, timeout=timeout)
        if not task.done():
            raise asyncio.TimeoutError()
        return task.result()
    finally:
        if not task.done():
            task.cancel()
            await asyncio.wait({task})
        if not task.cancelled():
            # Asyncio logs errors which nobody has looked at
            task.exception()


def get_event_loop():
    try:
        loop = asyncio.get_event_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        _our_loops.add(loop)
    return loop


_our_loops = weakref.WeakSet()


def is_our_loop(loop: asyncio.AbstractEventLoop) -> bool:
    """Did we create this event loop? Then nobody else runs it."""
    return loop in _our_loops


async def cancel(*tasks):
    """Useful for cleaning up tasks in tests"""
    # pylint: disable=broad-except
    ex = None
    for task in tasks:
        if task is None:
            continue

        # Cancel all the tasks any pull out any exceptions
        if not task.cancelled():
            task.cancel()
        try:
            await task
            task.result()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            # If there was an exception, and this is the first
            # exception we've seen, then stash it away for later
            if ex is None:
                ex = e

    # Now raise the first exception we saw, if any
    if ex:
        raise ex


def of_this_loop(tasks) -> list:
    """Tasks can only be cancelled and awaited in the event loop which runs them"""
    return [task for task in tasks if task.get_loop() is asyncio.get_running_loop()]


async def cancel_and_log_exceptions(*tasks):
    """Cancel tasks and log any exceptions

    This is useful when shutting down, when tasks need to be cancelled any anything
    that goes wrong should be logged but will not otherwise be dealt with.
    """
    for task in tasks:
        try:
            await cancel(task)
        except Exception as e:
            # pylint: disable=broad-except
            logger.info(
                "Error encountered when shutting down task %s. Exception logged, will now move on.",
                task,
            )


# A global collection of thread pool executors we use
# when operating `lightbus run`. These are long-lived
# as each thread has its own network connections. We then access this collection
# within `lightbus run` to gracefully tear it down.
thread_pool_executors: dict[str, ThreadPoolExecutor] = {}


def shutdown_thread_pool_executors():
    """Wait for the threads to finish"""
    for type_name in list(thread_pool_executors):
        thread_pool_executors.pop(type_name).shutdown(wait=True)


if hasattr(os, "register_at_fork"):
    # The threads of the parent process do not exist in a forked one
    os.register_at_fork(after_in_child=thread_pool_executors.clear)


async def run_user_provided_callable(callable_, args, kwargs, type_name):
    """Run user provided code

    If the callable is blocking (i.e. a regular function) it will be
    moved to its own thread and awaited. The purpose of this thread is to:

        1. Allow other tasks to continue as normal
        2. Allow user code to start its own event loop where needed

    If an async function is provided it will be awaited as-is, and no
    child thread will be created.

    An object which can be called, or a decorated function, may turn out to be async only
    once it has been called. What it returned is then awaited here.

    When a worker stops, it waits for functions in threads, and interrupts async functions.

    The callable will be called with the given args and kwargs
    """

    def call_in_thread():
        try:
            return callable_(*args, **kwargs)
        except StopIteration as e:
            # Futures do not accept this type of error
            raise RuntimeError(f"{callable_} raised StopIteration") from e

    try:
        if asyncio.iscoroutinefunction(callable_):
            result = callable_(*args, **kwargs)
        else:
            # Create the ThreadPoolExecutor if we don't have it
            if type_name not in thread_pool_executors:
                thread_pool_executors[type_name] = ThreadPoolExecutor(
                    thread_name_prefix=f"{type_name}_user_tpe", max_workers=10
                )

            # Hand the callable to the executor and await the result
            with finish_before_stop():
                result = await asyncio.get_running_loop().run_in_executor(
                    thread_pool_executors[type_name], call_in_thread
                )

        if asyncio.iscoroutine(result):
            with interrupt_once():
                result = await result
        return result
    except Exception as e:
        logger.debug(f"Error in user provided callable {callable_}: {repr(e)}")
        if (
            isinstance(e, RuntimeError)
            and str(e).lower() == "cannot schedule new futures after shutdown"
        ):
            raise LightbusShutdownInProgress()
        raise


async def call_every(*, callback, timedelta: datetime.timedelta, also_run_immediately: bool):
    """Call callback every timedelta

    If also_run_immediately is set then the callback will be called before any waiting
    happens. If the callback's result is awaitable then it will be awaited

    Callback execution time is accounted for in the scheduling. If the execution takes
    2 seconds, and timedelta is 10 seconds, then call_every() will wait 8 seconds
    before the subsequent execution.
    """
    first_run = True
    while not is_stopping():
        start_time = time()
        if not first_run or also_run_immediately:
            try:
                await run_user_provided_callable(
                    callback, args=[], kwargs={}, type_name="background"
                )
            except LightbusShutdownInProgress:
                return
        if is_stopping():
            return
        total_execution_time = time() - start_time
        sleep_time = max(0.0, timedelta.total_seconds() - total_execution_time)
        await asyncio.sleep(sleep_time)
        first_run = False


async def call_on_schedule(callback, schedule: "Job", also_run_immediately: bool):
    first_run = True
    while not is_stopping():
        schedule._schedule_next_run()

        if not first_run or also_run_immediately:
            schedule.last_run = datetime.datetime.now()
            await run_user_provided_callable(callback, args=[], kwargs={}, type_name="background")

        if is_stopping():
            return
        td = schedule.next_run - datetime.datetime.now()
        await asyncio.sleep(td.total_seconds())
        first_run = False
