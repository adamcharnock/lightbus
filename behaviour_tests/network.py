"""Passes connections on to Redis. See Network in harness.py.

    python network.py <port to listen on> <port of Redis>

On SIGUSR1, all present connections go silent: they stay open, but nothing gets through any more.
On SIGUSR2, the next RPC call gets through to Redis, but in place of the answer its connection closes.
"""

import asyncio
import sys
from signal import SIGUSR1, SIGUSR2

generation = 0
lose_next_answer = False


async def pass_on(reader, writer, my_generation, is_from_client, state):
    global lose_next_answer
    try:
        while data := await reader.read(65536):
            if is_from_client and lose_next_answer and b"RPUSH" in data:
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
    try:
        redis_reader, redis_writer = await asyncio.open_connection("127.0.0.1", redis_port)
    except ConnectionError:
        client_writer.close()
        return
    state = {}
    await asyncio.gather(
        pass_on(client_reader, redis_writer, generation, True, state),
        pass_on(redis_reader, client_writer, generation, False, state),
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


port, redis_port = map(int, sys.argv[1:])
asyncio.run(main())
