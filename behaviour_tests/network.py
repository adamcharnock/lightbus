"""Passes connections on to Redis. See Network in harness.py.

    python network.py <port to listen on> <settings file>

The settings are read again for each new connection. They are the port of Redis, how many bytes per
second get through in each direction, and a command: the first connection which sends it goes silent.

On SIGUSR1, all present connections go silent: they stay open, but nothing gets through any more.
On SIGUSR2, the next RPC call or event gets through to Redis, but in place of the answer its connection closes.
"""

import asyncio
import json
import sys
from pathlib import Path
from signal import SIGUSR1, SIGUSR2

generation = 0
lose_next_answer = False
commands_seen = set()


async def pass_on(reader, writer, my_generation, is_from_client, state, settings):
    global lose_next_answer
    speed = settings["bytes_per_second"]
    silent_at = settings["silent_at"]
    try:
        while data := await reader.read(speed // 20 if speed else 65536):
            if speed:
                await asyncio.sleep(len(data) / speed)
            if is_from_client and silent_at and silent_at.encode() in data:
                if silent_at not in commands_seen:
                    commands_seen.add(silent_at)
                    my_generation = None
            if is_from_client and lose_next_answer and (b"RPUSH" in data or b"XADD" in data):
                lose_next_answer = False
                state["lose_answer"] = True
            elif not is_from_client and state.get("lose_answer"):
                break
            if my_generation == generation:
                writer.write(data)
                await writer.drain()
    except ConnectionError:
        pass
    # The end of a silent connection does not get through either
    if my_generation == generation:
        writer.close()


async def connect(client_reader, client_writer):
    settings = json.loads(settings_file.read_text())
    try:
        redis_reader, redis_writer = await asyncio.open_connection("127.0.0.1", settings["port"])
    except ConnectionError:
        client_writer.close()
        return
    state = {}
    await asyncio.gather(
        pass_on(client_reader, redis_writer, generation, True, state, settings),
        pass_on(redis_reader, client_writer, generation, False, state, settings),
    )


def silence():
    global generation
    generation += 1


def lose_answer():
    global lose_next_answer
    lose_next_answer = True


async def main():
    asyncio.get_running_loop().add_signal_handler(SIGUSR1, silence)
    asyncio.get_running_loop().add_signal_handler(SIGUSR2, lose_answer)
    server = await asyncio.start_server(connect, "127.0.0.1", port)
    await server.serve_forever()


port, settings_file = int(sys.argv[1]), Path(sys.argv[2])
asyncio.run(main())
