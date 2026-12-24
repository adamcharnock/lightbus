import asyncio
from typing import Callable, List, Union

from lightbus.api import ApiRegistry
from lightbus.client.utilities import ErrorQueueType
from lightbus.config import Config
from lightbus.exceptions import HandlerWasCancelled, SchemaNotFound, UnknownApi, ValidationError
from lightbus.hooks import HookRegistry
from lightbus.message import EventMessage, ResultMessage, RpcMessage
from lightbus.schema import Schema
from lightbus.transports.registry import TransportRegistry
from lightbus.utilities.async_tools import of_this_loop, run_user_provided_callable
from lightbus.utilities.worker_tasks import WorkerTask, is_interrupted


class BaseSubClient:
    def __init__(
        self,
        api_registry: ApiRegistry,
        hook_registry: HookRegistry,
        transport_registry: TransportRegistry,
        config: Config,
        schema: Schema,
        error_queue: ErrorQueueType,
    ):
        self.api_registry = api_registry
        self.hook_registry = hook_registry
        self.transport_registry = transport_registry
        self.config = config
        self.schema = schema
        self.error_queue = error_queue
        self.worker_tasks: List[WorkerTask] = []

    async def _run_handler(self, handler: Callable, args: list, kwargs: dict, type_name: str):
        try:
            return await run_user_provided_callable(handler, args, kwargs, type_name)
        except asyncio.CancelledError as e:
            if is_interrupted():
                raise
            # This is an error like any other. Without a new type of error, the task which runs the
            # handler would end as if someone had told it to.
            raise HandlerWasCancelled(
                f"{handler} raised a CancelledError. It probably waited for a task which was"
                " cancelled."
            ) from e

    async def stop(self):
        """Stop the work which this client does for the worker"""
        await asyncio.gather(*(task.stop() for task in of_this_loop(self.worker_tasks)))

    async def close(self, all_threads: bool = False):
        """Close the connections of the current thread, or of all"""

    async def _validate(
        self, validate: Callable, message: Union[EventMessage, RpcMessage, ResultMessage]
    ):
        """Before we refuse a message, make sure that we have the latest schema"""
        try:
            validate(self.config, self.schema, message)
        except (UnknownApi, SchemaNotFound, ValidationError):
            if message.api_name in self.schema.local_schemas:
                raise
            old_schema = self.schema.remote_schemas.get(message.api_name)
            await self.schema.refresh()
            if self.schema.remote_schemas.get(message.api_name) == old_schema:
                raise
            validate(self.config, self.schema, message)
