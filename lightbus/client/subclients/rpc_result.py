import asyncio
import logging
import time
from typing import List

from lightbus.api import Api
from lightbus.client.subclients.base import BaseSubClient
from lightbus.client.utilities import start_worker_task, validate_event_or_rpc_name
from lightbus.client.validator import validate_outgoing, validate_incoming
from lightbus.exceptions import (
    NoApisToListenOn,
    SuddenDeathException,
    LightbusWorkerError,
    LightbusTimeout,
)
from lightbus.log import L, Bold
from lightbus.message import ResultMessage, RpcMessage
from lightbus.transports.pool import TransportPool
from lightbus.utilities.async_tools import wait_for
from lightbus.utilities.worker_tasks import finish_before_stop, is_stopping
from lightbus.utilities.casting import cast_to_signature
from lightbus.utilities.deforming import deform_to_bus
from lightbus.utilities.frozendict import frozendict
from lightbus.utilities.human import human_time

logger = logging.getLogger(__name__)

# In seconds. A call is sent even if its caller does not want to wait for the result.
TIME_TO_SEND = 1


class RpcResultClient(BaseSubClient):
    """Functionality for both RPCs and results"""

    async def consume_rpcs(self, apis: List[Api] = None):
        """Start a background task to consume RPCs

        This will consumer RPCs on APIs which have been registered with this
        bus client.
        """
        if apis is None:
            apis = self.api_registry.all()

        if not apis:
            raise NoApisToListenOn(
                "No APIs to consume on in consume_rpcs(). Either this method was called with apis=[], "
                "or the API registry is empty."
            )

        # Not all APIs will necessarily be served by the same transport, so group them accordingly
        rpc_transports = self.transport_registry.get_rpc_transports([api.meta.name for api in apis])
        for rpc_transport, api_names in rpc_transports.items():
            transport_apis = [self.api_registry.get(api_name) for api_name in api_names]
            self.worker_tasks.append(
                start_worker_task(
                    self._consume_rpcs(rpc_transport, transport_apis),
                    self.error_queue,
                    name=f"the task which serves the RPCs of {', '.join(api_names)}",
                )
            )

    async def _consume_rpcs(self, rpc_transport: TransportPool, apis: List[Api]):
        while not is_stopping():
            rpc_messages = await rpc_transport.consume_rpcs(apis)
            for rpc_message in rpc_messages:
                await self._execute_rpc(rpc_message)

    async def call_rpc_remote(
        self, api_name: str, name: str, kwargs: dict = frozendict(), options: dict = frozendict()
    ):
        """Perform an RPC call

        Call an RPC and return the result.
        """
        kwargs = deform_to_bus(kwargs)
        rpc_message = RpcMessage(api_name=api_name, procedure_name=name, kwargs=kwargs)
        validate_event_or_rpc_name(api_name, "rpc", name)

        logger.info("📞  Calling remote RPC {}.{}".format(Bold(api_name), Bold(name)))

        await self._validate(validate_outgoing, rpc_message)

        await self.hook_registry.execute("before_rpc_call", rpc_message=rpc_message)

        start_time = time.monotonic()
        timeout = options.get("timeout", self.config.api(api_name).rpc_timeout)
        try:
            result_message = await self._send_and_receive(
                rpc_message, {**options, "timeout": timeout}, start_time
            )
        except asyncio.TimeoutError:
            call_time = time.monotonic() - start_time
            if timeout is None or call_time < timeout:
                # Not our timeout, but one of the network
                raise
            raise LightbusTimeout(
                f"Timeout when calling RPC {rpc_message.canonical_name} after waiting for {human_time(call_time)}. "
                f"It is possible no Lightbus process is serving this API, or perhaps it is taking "
                f"too long to process the request. In which case consider raising the 'rpc_timeout' "
                f"config option."
            ) from None

        call_time = time.monotonic() - start_time

        await self.hook_registry.execute(
            "after_rpc_call", rpc_message=rpc_message, result_message=result_message
        )

        if not result_message.error:
            logger.info(
                L(
                    "🏁  Remote call of {} completed in {}",
                    Bold(rpc_message.canonical_name),
                    human_time(call_time),
                )
            )
        else:
            logger.warning(
                L(
                    "⚡ Error during remote call of RPC {}. Took {}: {}",
                    Bold(rpc_message.canonical_name),
                    human_time(call_time),
                    result_message.result,
                )
            )
            raise LightbusWorkerError(
                "Error while calling {}: {}\nRemote stack trace:\n{}".format(
                    rpc_message.canonical_name, result_message.result, result_message.trace
                )
            )

        await self._validate(validate_incoming, result_message)

        return result_message.result

    async def _send_and_receive(
        self, rpc_message: RpcMessage, options: dict, start_time: float
    ) -> ResultMessage:
        timeout = options["timeout"]
        rpc_transport = self.transport_registry.get_rpc_transport(rpc_message.api_name)
        result_transport = self.transport_registry.get_result_transport(rpc_message.api_name)

        # TODO: Perhaps move return_path out of RpcMessage, as this feels a little gross
        rpc_message.return_path = await result_transport.get_return_path(rpc_message)
        await wait_for(
            rpc_transport.call_rpc(rpc_message, options=options),
            timeout=None if timeout is None else max(timeout, TIME_TO_SEND),
        )
        return await wait_for(
            result_transport.receive_result(
                rpc_message=rpc_message, return_path=rpc_message.return_path, options=options
            ),
            timeout=None if timeout is None else start_time + timeout - time.monotonic(),
        )

    async def _call_rpc_local(self, api_name: str, name: str, kwargs: dict = frozendict()):
        api = self.api_registry.get(api_name)
        validate_event_or_rpc_name(api_name, "rpc", name)

        start_time = time.time()
        try:
            method = getattr(api, name)
            if self.config.api(api_name).cast_values:
                kwargs = cast_to_signature(kwargs, method)
            result = await self._run_handler(method, args=[], kwargs=kwargs, type_name="rpc")
        except (asyncio.CancelledError, SuddenDeathException):
            raise
        except Exception as e:
            logging.exception(e)
            logger.warning(
                L(
                    "⚡  Error while executing {}.{}. Took {}",
                    Bold(api_name),
                    Bold(name),
                    human_time(time.time() - start_time),
                )
            )
            raise
        else:
            logger.info(
                L(
                    "⚡  Executed {}.{} in {}",
                    Bold(api_name),
                    Bold(name),
                    human_time(time.time() - start_time),
                )
            )
            return result

    async def close(self):
        await self.stop()
        for transport in (
            *self.transport_registry.get_all_rpc_transports(),
            *self.transport_registry.get_all_result_transports(),
        ):
            await transport.close()

    async def _execute_rpc(self, rpc_message: RpcMessage):
        """An RPC call has been received and must be executed locally"""
        await self.schema.ensure_loaded_from_bus()
        await self._validate(validate_incoming, rpc_message)

        await self.hook_registry.execute("before_rpc_execution", rpc_message=rpc_message)
        try:
            result = await self._call_rpc_local(
                api_name=rpc_message.api_name,
                name=rpc_message.procedure_name,
                kwargs=rpc_message.kwargs,
            )
            result = deform_to_bus(result)
        except SuddenDeathException:
            # Used to simulate message failure for testing
            return
        except Exception as e:
            result = e

        # The work is done, so the caller should also get the result
        with finish_before_stop():
            await self._send_result(rpc_message, result)

    async def _send_result(self, rpc_message: RpcMessage, result):
        result_message = ResultMessage(
            result=result,
            rpc_message_id=rpc_message.id,
            api_name=rpc_message.api_name,
            procedure_name=rpc_message.procedure_name,
        )
        await self.hook_registry.execute(
            "after_rpc_execution", rpc_message=rpc_message, result_message=result_message
        )

        result_transport = self.transport_registry.get_result_transport(rpc_message.api_name)
        if not result_message.error:
            try:
                await self._validate(validate_outgoing, result_message)
                await result_transport.send_result(
                    rpc_message, result_message, rpc_message.return_path
                )
                return
            except Exception as e:
                # The result has the wrong type, or cannot be encoded. The caller should know.
                logger.exception(e)
                result_message = ResultMessage(
                    result=e,
                    rpc_message_id=rpc_message.id,
                    api_name=rpc_message.api_name,
                    procedure_name=rpc_message.procedure_name,
                )

        await result_transport.send_result(rpc_message, result_message, rpc_message.return_path)
