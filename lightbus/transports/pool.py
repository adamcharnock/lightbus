import asyncio
import os
import threading
import time
import weakref
from collections import defaultdict, deque
from inspect import iscoroutinefunction, isasyncgenfunction
from typing import (
    AsyncGenerator,
    Deque,
    Dict,
    Generic,
    List,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    Type,
    TypeVar,
    TYPE_CHECKING,
)

from lightbus.utilities.async_tools import is_our_loop
from lightbus.exceptions import (
    TransportPoolIsClosed,
    CannotShrinkEmptyPool,
    CannotProxySynchronousMethod,
    CannotProxyPrivateMethod,
    CannotProxyProperty,
)

if TYPE_CHECKING:
    # pylint: disable=unused-import,cyclic-import
    from lightbus.config import Config
    from lightbus.transports.base import Transport

    VT = TypeVar("VT", bound=Transport)
else:
    VT = TypeVar("VT")


# An event loop keeps this many transports which are not in use, and closes those which nobody has
# used for so many seconds
MAX_IDLE = 100
MAX_IDLE_SECONDS = 60


class LoopTransports(Generic[VT]):
    """The transports which belong to one event loop"""

    def __init__(self):
        self.thread = threading.current_thread()
        # The one used last is at the end, with the time at which it was checked in
        self.idle: Deque[Tuple[VT, float]] = deque()
        self.in_use: Set[VT] = set()
        self.closer: Optional[AsyncGenerator] = None


class TransportPool(Generic[VT]):
    """Pool for managing access to transports

    The pool offers the async methods of its transports. Each call uses a transport which nobody
    else is using at the time:

        await transport_pool.send_event(...)

    If you need the transport itself, then use the pool as a context manager:

        async with transport_pool as transport:
            transport.send_event(...)

    Network connections only work in the event loop in which they were opened. The pool therefore
    keeps the transports of each event loop apart. This is the only part of Lightbus which has to
    know about event loops, and any thread can use the pool.

    Nobody has to wait for a transport. If none is idle then the pool creates another one.
    """

    def __init__(self, transport_class: Type[VT], transport_config: NamedTuple, config: "Config"):
        self.transport_class = transport_class
        self.transport_config = transport_config
        self.config = config
        self._this_thread = threading.local()

        self._loops: Dict[asyncio.AbstractEventLoop, LoopTransports[VT]] = {}
        # Never held while waiting for something
        self._lock = threading.Lock()
        self._entered: Dict[asyncio.Task, List[VT]] = {}
        _pools[id(self)] = self

    def __repr__(self):
        return f"<Pool of {self.transport_class.__name__} at 0x{id(self):02x} to {self}>"

    def __hash__(self):
        # The configuration can hold a dict, which has no hash
        return hash(self.transport_class)

    def __eq__(self, other):
        return isinstance(other, TransportPool) and (
            (self.transport_class, self.transport_config)
            == (other.transport_class, other.transport_config)
        )

    def __str__(self):
        # Here we create an un-opened transport and stringify it.
        # This means we can display nice redis URLs when displaying the pool
        # for debugging output.
        transport = self._instantiate_transport()
        return str(transport)

    @property
    def closed(self) -> bool:
        """Is the pool closed for the current thread?"""
        return getattr(self._this_thread, "closed", False)

    async def _this_loop(self) -> LoopTransports[VT]:
        loop = asyncio.get_running_loop()
        transports = self._loops.get(loop)
        if not transports:
            transports = LoopTransports()
            transports.closer = self._close_at_end_of_loop(transports)
            await transports.closer.__anext__()
            with self._lock:
                self._loops[loop] = transports
        transports.thread = threading.current_thread()
        return transports

    async def _close_at_end_of_loop(self, transports: LoopTransports[VT]):
        """Close the idle transports when asyncio.run() is done

        It closes all generators which are still open at that time, so this is one.
        """
        try:
            yield
        finally:
            while transports.idle:
                transport, _ = transports.idle.popleft()
                await self._close_transport(transport)

    async def _drop_unused(self, transports: LoopTransports[VT]):
        """Close what nobody needs any more"""
        if self._has_ended_loops():
            _close_ended_loops()

        idle = transports.idle
        while idle and (
            self.closed or len(idle) > MAX_IDLE or idle[0][1] < time.monotonic() - MAX_IDLE_SECONDS
        ):
            transport, _ = idle.popleft()
            await self._close_transport(transport)

    def _has_ended_loops(self) -> bool:
        with self._lock:
            return any(self._has_ended(*item) for item in self._loops.items())

    @staticmethod
    def _has_ended(loop: asyncio.AbstractEventLoop, transports: LoopTransports[VT]) -> bool:
        return loop.is_closed() or not (transports.thread.is_alive() or loop.is_running())

    def _pop_ended_loops(self) -> Dict[asyncio.AbstractEventLoop, LoopTransports[VT]]:
        with self._lock:
            ended = {
                loop: transports
                for loop, transports in self._loops.items()
                if self._has_ended(loop, transports)
            }
            for loop in ended:
                del self._loops[loop]
        return ended

    async def grow(self):
        await self.checkin(await self._create_transport())

    async def shrink(self):
        try:
            transport, _ = (await self._this_loop()).idle.pop()
        except IndexError:
            raise CannotShrinkEmptyPool("Transport pool is already empty, cannot shrink it further")
        await self._close_transport(transport)

    async def checkout(self) -> VT:
        if self.closed:
            raise TransportPoolIsClosed("Cannot get a connection, transport pool is closed")

        transports = await self._this_loop()
        if transports.idle:
            transport, _ = transports.idle.pop()
        else:
            transport = await self._create_transport()
        transports.in_use.add(transport)
        return transport

    async def checkin(self, transport: VT):
        transports = await self._this_loop()
        transports.in_use.discard(transport)
        transports.idle.append((transport, time.monotonic()))
        await self._drop_unused(transports)

    @property
    def free(self) -> int:
        with self._lock:
            return sum(len(transports.idle) for transports in self._loops.values())

    @property
    def in_use(self) -> int:
        with self._lock:
            return sum(len(transports.in_use) for transports in self._loops.values())

    @property
    def total(self) -> int:
        return self.free + self.in_use

    async def __aenter__(self) -> VT:
        transport = await self.checkout()
        self._entered.setdefault(asyncio.current_task(), []).append(transport)
        return transport

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        task = asyncio.current_task()
        transport = self._entered[task].pop()
        if not self._entered[task]:
            del self._entered[task]
        await self.checkin(transport)

    async def close(self):
        """Close the pool for the current thread, and the idle transports of its event loop

        Transports which are in use are closed when they are checked in. Other threads can still
        use the pool.
        """
        self._this_thread.closed = True
        await self._drop_unused(await self._this_loop())

    def _after_fork_in_child(self) -> Dict[asyncio.AbstractEventLoop, LoopTransports[VT]]:
        """Start again without any transports, and return those of the parent process"""
        inherited, self._loops, self._lock = self._loops, {}, threading.Lock()
        return inherited

    def _instantiate_transport(self) -> VT:
        """Instantiate a transport without opening it"""
        return self.transport_class.from_config(
            config=self.config, **self.transport_config._asdict()
        )

    async def _create_transport(self) -> VT:
        """Return an opened transport"""
        new_transport = self._instantiate_transport()
        await new_transport.open()
        return new_transport

    async def _close_transport(self, transport: VT):
        """Close a specific transport"""
        await transport.close()

    def __getattr__(self, item):
        async def fn_pool_wrapper(*args, **kwargs):
            transport = await self.checkout()
            try:
                return await getattr(transport, item)(*args, **kwargs)
            finally:
                await self.checkin(transport)

        async def gen_pool_wrapper(*args, **kwargs):
            transport = await self.checkout()
            values = getattr(transport, item)(*args, **kwargs)
            try:
                async for value in values:
                    yield value
            finally:
                await values.aclose()
                await self.checkin(transport)

        attr = getattr(self.transport_class, item, None)

        if not attr:
            raise AttributeError(
                f"Neither the transport pool {repr(self)} nor the transport with class "
                f"{repr(self.transport_class)} has an attribute named {item}"
            )
        elif item[0] == "_":
            raise CannotProxyPrivateMethod(
                f"Cannot proxy private method calls to transport. Use the pool's async context or "
                f"checkout() method if you really need to access private methods. (Private methods "
                f"are ones whose name starts with an underscore)"
            )
        elif not callable(attr):
            raise CannotProxyProperty(
                f"Cannot proxy property access on transports. Use the pool's async context or "
                f"checkout() method to get access to a transport directly."
            )
        else:
            if iscoroutinefunction(attr):
                return fn_pool_wrapper
            elif isasyncgenfunction(attr):
                return gen_pool_wrapper
            else:
                raise CannotProxySynchronousMethod(
                    f"{self.transport_class.__name__}.{item}() is synchronous "
                    "and must be accessed directly and not via the pool"
                )


_pools: "weakref.WeakValueDictionary[int, TransportPool]" = weakref.WeakValueDictionary()
_inherited = []
_closing_loops = threading.Lock()


def _close_ended_loops():
    """Close the loops which we created for threads that have ended, with their transports

    Several pools can have transports in the same loop, and only one thread can run it.
    """
    ended = defaultdict(list)
    with _closing_loops:
        for pool in list(_pools.values()):
            for loop, transports in pool._pop_ended_loops().items():
                ended[loop].append(transports)

    for loop, all_transports in ended.items():
        # Connections can only be closed in their own loop, and nobody runs it any more. The user may
        # still need any other loop. Python then closes the connections.
        if not loop.is_closed() and is_our_loop(loop):
            threading.Thread(
                target=_close_loop, args=(loop, all_transports), name="lightbus_close_transports"
            ).start()


def _close_loop(loop: asyncio.AbstractEventLoop, all_transports: List[LoopTransports]):
    try:
        for transports in all_transports:
            loop.run_until_complete(transports.closer.aclose())
    finally:
        loop.close()


def _after_fork_in_child():
    """Do not touch the connections of the parent process

    A forked process has the same sockets as its parent, and shares the parent's list of sockets to
    watch (epoll). Closing a connection here would remove it from that list, and the parent would
    wait for ever. So we keep all of them unused, and only close our access to the list.
    """
    global _closing_loops
    _closing_loops = threading.Lock()
    needs_new_loop = False
    for pool in list(_pools.values()):
        inherited = pool._after_fork_in_child()
        _inherited.append(inherited)
        for loop, transports in inherited.items():
            if transports.thread is threading.current_thread() and not loop.is_closed():
                needs_new_loop = True
            selector = getattr(loop, "_selector", None)
            if selector:
                selector.close()

    if needs_new_loop:
        asyncio.set_event_loop(asyncio.new_event_loop())


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)
