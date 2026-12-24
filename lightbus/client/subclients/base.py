from lightbus.api import ApiRegistry
from lightbus.client.utilities import ErrorQueueType
from lightbus.config import Config
from lightbus.hooks import HookRegistry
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

    async def close(self):
        pass
