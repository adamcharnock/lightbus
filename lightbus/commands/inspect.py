import argparse
import json
import logging
import re
from asyncio import sleep
from datetime import datetime
from hashlib import sha1
from shutil import copyfileobj
from tempfile import TemporaryFile

import sys
from fnmatch import fnmatch
from pathlib import Path
from typing import Optional, List

from jsonpath_ng.exceptions import JSONPathError
from jsonpath_ng.ext import parse as parse_json_path

from lightbus import EventMessage, BusPath, EventTransport, ValidationError
from lightbus.commands import utilities as command_utilities
from lightbus.plugins import PluginRegistry
from lightbus.utilities.async_tools import block
from lightbus.utilities.casting import cast_to_signature, get_parameter_hints

CACHE_PATH = Path("~/.lightbus/inspect_cache").expanduser()

logger = logging.getLogger(__name__)


class Command:
    def setup(self, parser, subparsers):
        parser_inspect = subparsers.add_parser(
            "inspect",
            help="Inspect events on the bus",
            formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        )
        group = parser_inspect.add_argument_group(title="Inspect command arguments")
        group.add_argument(
            "--json-path",
            "-j",
            help="Search event body json for the givn value. Eg. address.city=London",
            metavar="JSON_SEARCH",
        )
        group.add_argument(
            "--id",
            "-i",
            help="Find a single event with this Lightbus event ID",
            metavar="LIGHTBUS_EVENT_ID",
        )
        group.add_argument(
            "--native-id",
            "-n",
            help="Find a single event with this broker-native ID",
            metavar="NATIVE_EVENT_ID",
        )
        group.add_argument(
            "--api",
            "-a",
            help="Find events for this API name. Supports the '*' wildcard.",
            metavar="API_NAME",
        )
        group.add_argument(
            "--event",
            "-e",
            help="Find events for this event name. Supports the '*' wildcard.",
            metavar="EVENT_NAME",
        )
        group.add_argument(
            "--version",
            "-v",
            help="Find events with the specified version number. Can be prefixed by <, >, <=, >=",
            metavar="VERSION_NUMBER",
        )
        group.add_argument(
            "--format",
            "-F",
            help="Formatting style. One of json, pretty, or human.",
            metavar="FORMAT",
            default="json",
            choices=("json", "pretty", "human"),
        )
        group.add_argument(
            "--cache-only", "-c", help="Search the local cache only", action="store_true"
        )
        group.add_argument(
            "--follow",
            "-f",
            help=(
                "Continually listen for new events matching the search criteria. "
                "May only be used on a single API"
            ),
            action="store_true",
        )
        group.add_argument(
            "--validate",
            "-d",
            help=(
                "Validate displayed events against the bus schema. Only available "
                "when --format is set to 'human' (experimental)"
            ),
            action="store_true",
        )
        group.add_argument(
            "--show-casting",
            "-C",
            help=(
                "Show how the message values will be casted for each event listener (experimental)"
            ),
            action="store_true",
        )
        group.add_argument("--internal", "-I", help="Include internal APIs", action="store_true")

        command_utilities.setup_common_arguments(parser_inspect)
        parser_inspect.set_defaults(func=self.handle)

    def handle(self, args, config, plugin_registry: PluginRegistry):
        """Entrypoint for the inspect command"""
        command_utilities.setup_logging(args.log_level or "warning", config)
        bus_module, bus = command_utilities.import_bus(args)
        api_names: List[str]

        block(bus.client.lazy_load_now())

        # Locally registered APIs
        api_names = [api.meta.name for api in bus.client.api_registry.all()]

        # APIs registered to other services on the bus
        for api_name in bus.client.schema.api_names:
            if api_name not in api_names:
                api_names.append(api_name)

        if not args.internal and not args.api:
            # Hide internal APIs if we don't want them
            api_names = [api_name for api_name in api_names if not api_name.startswith("internal.")]

        api_names = [n for n in api_names if not args.api or self.wildcard_match(args.api, n)]
        if args.api and not api_names:
            sys.stderr.write(
                f"Specified API was not found locally or within the schema on the bus.\n"
                f"Ensure a Lightbus worker is running for this API.\n"
                f"Cannot continue.\n"
            )
            sys.exit(1)

        if len(api_names) != 1 and args.follow:
            sys.stderr.write(
                f"The --follow option is only available when following a single API.\n"
                f"Please specify the --api option to select a single API to follow.\n"
            )
            sys.exit(1)

        if args.show_casting:
            # The listeners are set up in these hooks
            block(bus.client.hook_registry.execute("before_worker_start"))

        try:
            for api_name in api_names:
                logger.debug(f"Inspecting {api_name}")
                block(self.search_in_api(args, api_name, bus))
        except KeyboardInterrupt:
            logger.info("Stopped by user")

    async def search_in_api(self, args, api_name: str, bus: BusPath):
        transport_pool = bus.client.transport_registry.get_event_transport(api_name)
        async with transport_pool as transport:
            histories = [
                EventHistory(transport, api_name, event_name, source=str(transport_pool))
                for event_name in self.get_event_names(args, api_name, transport, bus)
            ]
            async for message in self.get_messages(args, histories):
                if self.match_message(args, message):
                    self.output(args, transport, message, bus)

    def get_event_names(
        self, args, api_name: str, transport: EventTransport, bus: BusPath
    ) -> List[str]:
        """The names to ask the transport for, which only knows '*' as a wildcard"""
        if args.event and not re.search(r"[*?\[]", args.event):
            return [args.event]
        elif getattr(transport, "stream_use", None) == "per_event":
            # There is no stream which holds all events
            names = [name for api, name in bus.client.schema.events if api == api_name]
            return [n for n in names if not args.event or self.wildcard_match(args.event, n)]
        else:
            return ["*"]

    async def get_messages(self, args, histories: List["EventHistory"]):
        """Yields messages from the caches, and then from the event transport"""
        for history in histories:
            if args.cache_only and not history.cache_file.exists():
                sys.stderr.write(
                    f"No cache file exists for {history.api_name}.{history.event_name}, but"
                    " --cache-only was specified\n"
                )
                sys.exit(1)

            for message in history.read_cache():
                yield message

        if args.cache_only:
            return

        while True:
            for history in histories:
                async for message in history.read_new():
                    yield message
            if not args.follow:
                return
            await sleep(1)

    def wildcard_match(self, pattern: str, s: str) -> bool:
        return fnmatch(s, pattern)

    def version_match(self, pattern: str, version: int) -> bool:
        """Does the given version match the given pattern"""
        match = re.fullmatch(r"(<=|>=|!=|<|>|=)?(\d+)", pattern)
        if not match:
            sys.stderr.write("Invalid version\n")
            sys.exit(1)

        comparator, version_ = match.groups()
        return self.compare(comparator or "=", left_value=version, right_value=int(version_))

    def json_match(self, query: str, data: dict) -> bool:
        """Does the given data match the given jsonpath query"""
        match = re.match(r"(.+?)(<=|>=|!=|<|>|=)(.+)", query)
        if not match:
            sys.stderr.write("Invalid json query\n")
            sys.exit(1)

        query, comparator, value = match.groups()
        try:
            path = parse_json_path(query)
        except JSONPathError as e:
            sys.stderr.write(f"Invalid json query: {e}\n")
            sys.exit(1)

        for found in path.find(data):
            if self.compare(comparator, found.value, self.parse_like(found.value, value)):
                return True

        return False

    def parse_like(self, found_value, text: str):
        """Texts are compared as they are, and anything else, such as a number, as JSON"""
        if isinstance(found_value, str):
            return text
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text

    def match_message(self, args, message: EventMessage) -> bool:
        """Does a message match the given search criteria?"""
        if args.id and args.id != message.id:
            return False

        if args.native_id and args.native_id != message.native_id:
            return False

        if args.event and not self.wildcard_match(args.event, message.event_name):
            return False

        if args.json_path and not self.json_match(args.json_path, message.kwargs):
            return False

        if args.version and not self.version_match(args.version, message.version):
            return False

        return True

    def output(self, args, transport: EventTransport, message: EventMessage, bus: BusPath):
        """Print out the given message"""

        serialized = transport.serializer(message)
        if args.format in ("json", "pretty"):
            if args.format == "pretty":
                dumped = json.dumps(serialized, indent=4)
            else:
                dumped = json.dumps(serialized)
            sys.stdout.write(dumped)
            sys.stdout.write("\n")
            sys.stdout.flush()

        elif args.format == "human":
            print(Colors.BGreen, end="")
            print(f" {message.api_name}.{message.event_name} ".center(80, "="))
            if hasattr(message, "datetime"):
                print(f" {message.datetime.strftime('%c')} ".center(80, " "))
            print(Colors.Reset, end="")

            print(f"\n{Colors.BWhite}Metadata:{Colors.Reset}")
            for k, v in message.get_metadata().items():
                print(f"    {str(k).ljust(20)}: {v}")

            print(f"\n{Colors.BWhite}Data:{Colors.Reset}")
            for k, v in message.get_kwargs().items():
                if isinstance(v, (dict, list)):
                    v = json.dumps(v, indent=4)
                    pad = " " * 24
                    v = "".join(pad + v for v in v.splitlines(keepends=True)).lstrip()
                print(f"    {str(k).ljust(20)}: {v}")

            if args.validate or args.show_casting:
                print(f"\n{Colors.BWhite}Extra:{Colors.Reset}")

            if args.validate:
                try:
                    bus.client.schema.validate_parameters(
                        message.api_name, message.event_name, message.kwargs
                    )
                except ValidationError as e:
                    validation_message = f"{Colors.Red}{e}{Colors.Reset}"
                else:
                    validation_message = f"{Colors.Green}Passed{Colors.Reset}"

                print(f"    Validation:         {validation_message}")

            if args.show_casting:
                for listener in bus.client.event_client._event_listeners:
                    if (message.api_name, message.event_name) not in listener.events:
                        continue

                    hints = get_parameter_hints(listener.callable, names=list(message.kwargs))
                    casted = cast_to_signature(
                        parameters=message.kwargs, callable=listener.callable
                    )
                    print(
                        f"\n    {Colors.BWhite}Casting for listener: {listener.name}{Colors.Reset}"
                    )

                    for key, value in message.kwargs.items():
                        if key not in hints:
                            continue
                        was = type(value)
                        via = hints[key]
                        now = type(casted[key])
                        color = Colors.Green if via == now else Colors.Red
                        print(
                            "        "
                            f"{color}{str(key).ljust(20)}: "
                            f"Received a '{was.__name__}', "
                            f"casted to a '{getattr(via, '__name__', via)}', "
                            f"result was a '{now.__name__}'"
                            f"{Colors.Reset}"
                        )

            print("\n")

        else:
            sys.stderr.write(f"Unknown output format '{args.format}'\n")
            sys.exit(1)

    def compare(self, comparator: str, left_value, right_value):
        """Utility for performing arbitrary comparisons"""
        lookup = {
            "=": lambda: left_value == right_value,
            "!=": lambda: left_value != right_value,
            "<": lambda: left_value < right_value,
            ">": lambda: left_value > right_value,
            "<=": lambda: left_value <= right_value,
            ">=": lambda: left_value >= right_value,
        }

        if comparator not in lookup:
            sys.stderr.write(f"Unknown comparator '{comparator}'\n")
            sys.exit(1)

        try:
            return lookup[comparator]()
        except TypeError:
            # Such as a number and a text, which have no order
            return False


class EventHistory:
    """The events of one API, read from a cache on disk and then from the event transport"""

    def __init__(self, transport: EventTransport, api_name: str, event_name: str, source: str):
        self.transport = transport
        self.api_name = api_name
        self.event_name = event_name
        self.cache_file = CACHE_PATH / self._make_file_name(source)
        self.newest: Optional[datetime] = None
        self.seen = set()

    def _make_file_name(self, source: str) -> str:
        key = "\0".join([source, self.api_name, self.event_name])
        name = f"{self.api_name}-{self.event_name.replace('*', 'all')}"
        name = re.sub(r"[^a-zA-Z0-9_-]", "_", name)
        return f"v2-{sha1(key.encode('utf8')).hexdigest()[:8]}-{name}.json"

    def _is_new(self, message: EventMessage) -> bool:
        if message.id in self.seen:
            return False
        self.seen.add(message.id)

        # Not all transports provide the time of a message. We then read everything each time.
        time = getattr(message, "datetime", None)
        if time and (not self.newest or time > self.newest):
            self.newest = time
        return True

    def read_cache(self):
        logger.debug(f"Loading from cache file {self.cache_file}")
        if self.cache_file.exists():
            with self.cache_file.open() as f:
                for line in f:
                    message = self.transport.deserializer(json.loads(line))
                    if self._is_new(message):
                        yield message

    async def read_new(self):
        """Read the messages which are new since the last time, the newest first

        They are added to the cache at the end. If we added them one by one, then a run which
        is interrupted would hide the older ones from all later runs.
        """
        CACHE_PATH.mkdir(parents=True, exist_ok=True)
        with TemporaryFile("w+", dir=CACHE_PATH) as new_messages:
            async for message in self.transport.history(
                api_name=self.api_name, event_name=self.event_name, start=self.newest
            ):
                if self._is_new(message):
                    new_messages.write(json.dumps(self.transport.serializer(message)) + "\n")
                    yield message

            # Events may hold private data
            self.cache_file.touch(mode=0o600)
            new_messages.seek(0)
            with self.cache_file.open("a") as f:
                copyfileobj(new_messages, f)


class Colors:
    # Reset
    Reset = "\033[0m"  # Text Reset

    # Regular Colors
    Black = "\033[0;30m"
    Red = "\033[0;31m"
    Green = "\033[0;32m"
    Yellow = "\033[0;33m"
    Blue = "\033[0;34m"
    Purple = "\033[0;35m"
    Cyan = "\033[0;36m"
    White = "\033[0;37m"

    # Bold
    BBlack = "\033[1;30m"
    BRed = "\033[1;31m"
    BGreen = "\033[1;32m"
    BYellow = "\033[1;33m"
    BBlue = "\033[1;34m"
    BPurple = "\033[1;35m"
    BCyan = "\033[1;36m"
    BWhite = "\033[1;37m"
