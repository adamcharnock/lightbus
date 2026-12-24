from typing import Callable, Union

from lightbus.api import ApiRegistry
from lightbus.client.utilities import ErrorQueueType
from lightbus.config import Config
from lightbus.exceptions import SchemaNotFound, UnknownApi, ValidationError
from lightbus.hooks import HookRegistry
from lightbus.message import EventMessage, ResultMessage, RpcMessage
from lightbus.schema import Schema
from lightbus.transports.registry import TransportRegistry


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
