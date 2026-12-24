import asyncio
import os
import threading
import weakref
from inspect import iscoroutinefunction, isasyncgenfunction
from typing import Dict, Generic, List, NamedTuple, Set, Type, TypeVar, TYPE_CHECKING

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


# Per event loop. Above this number, transports are closed when they are no longer in use.
MAX_IDLE = 100


class LoopTransports(Generic[VT]):
    """The transports which belong to one event loop"""

    def __init__(self):
        self.thread = threading.current_thread()
        self.idle: List[VT] = []
        self.in_use: Set[VT] = set()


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
        self.closed = False

        self._loops: Dict[asyncio.AbstractEventLoop, LoopTransports[VT]] = {}
        # Never held while waiting for something
        self._lock = threading.Lock()
        self._entered: Dict[asyncio.Task, List[VT]] = {}
        _pools[id(self)] = self

    def __repr__(self):
        return f"<Pool of {self.transport_class.__name__} at 0x{id(self):02x} to {self}>"

    def __hash__(self):
        return hash((self.transport_class, self.transport_config))

    def __eq__(self, other):
        return hash(self) == hash(other)

    def __str__(self):
        # Here we create an un-opened transport and stringify it.
        # This means we can display nice redis URLs when displaying the pool
        # for debugging output.
        transport = self._instantiate_transport()
        return str(transport)

    def _this_loop(self) -> LoopTransports[VT]:
        loop = asyncio.get_running_loop()
        with self._lock:
            if loop not in self._loops:
                # Forget the loops which will not run again. Their transports can no longer be
                # closed properly, but Python closes the connections.
                for other, transports in list(self._loops.items()):
                    if other.is_closed() or not transports.thread.is_alive():
                        del self._loops[other]
                self._loops[loop] = LoopTransports()
            return self._loops[loop]

    async def grow(self):
        self._this_loop().idle.append(await self._create_transport())

    async def shrink(self):
        try:
            transport = self._this_loop().idle.pop()
        except IndexError:
            raise CannotShrinkEmptyPool("Transport pool is already empty, cannot shrink it further")
        await self._close_transport(transport)

    async def checkout(self) -> VT:
        if self.closed:
            raise TransportPoolIsClosed("Cannot get a connection, transport pool is closed")

        transports = self._this_loop()
        transport = transports.idle.pop() if transports.idle else await self._create_transport()
        transports.in_use.add(transport)
        return transport

    async def checkin(self, transport: VT):
        transports = self._this_loop()
        transports.in_use.discard(transport)
        if self.closed or len(transports.idle) >= MAX_IDLE:
            await self._close_transport(transport)
        else:
            transports.idle.append(transport)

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
        """Close the pool, and the idle transports of this event loop

        Transports which are in use are closed when they are checked in.
        """
        self.closed = True
        idle = self._this_loop().idle
        while idle:
            await self._close_transport(idle.pop())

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


def _after_fork_in_child():
    """Do not touch the connections of the parent process

    A forked process has the same sockets as its parent, and shares the parent's list of sockets to
    watch (epoll). Closing a connection here would remove it from that list, and the parent would
    wait for ever. So we keep all of them unused, and only close our access to the list.
    """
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
