"""Passes connections on to Redis. See Network in harness.py.

    python network.py <port to listen on> <port of Redis>

On SIGUSR1, all present connections go silent: they stay open, but nothing gets through any more.
"""

import asyncio
import sys
from signal import SIGUSR1

generation = 0


async def pass_on(reader, writer, my_generation):
    try:
        while data := await reader.read(65536):
            if my_generation == generation:
                writer.write(data)
                await writer.drain()
    except ConnectionError:
        pass
    # The end of a silent connection does not get through either
    if my_generation == generation:
        writer.close()


async def connect(client_reader, client_writer):
    try:
        redis_reader, redis_writer = await asyncio.open_connection("127.0.0.1", redis_port)
    except ConnectionError:
        client_writer.close()
        return
    await asyncio.gather(
        pass_on(client_reader, redis_writer, generation),
        pass_on(redis_reader, client_writer, generation),
    )


def silence():
    global generation
    generation += 1


async def main():
    asyncio.get_running_loop().add_signal_handler(SIGUSR1, silence)
    server = await asyncio.start_server(connect, "127.0.0.1", port)
    await server.serve_forever()


port, redis_port = map(int, sys.argv[1:])
asyncio.run(main())
