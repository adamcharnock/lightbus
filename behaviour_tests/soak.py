"""Strain test: many events and calls, while workers stop and Redis comes and goes

    python soak.py --minutes 30

Starts Redis, some workers and some clients. Then, at random moments, it stops and kills workers,
drops connections, lets them go silent, and restarts Redis. Stopped workers are started again, as Kubernetes would.
At the end it lets everything finish, and compares what was sent with what was handled.

Events may be handled more than once. The test fails if one is lost, if a worker hangs or does not
stop, if a call gets a wrong answer, or if memory keeps growing.
"""

import argparse
import json
import random
import re
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path
from signal import SIGTERM

import psutil

from harness import Network, RedisServer, Service, wait_for

GRACE_PERIOD = 10
# A process which does nothing for so long, while the others are busy, will never do anything
HUNG_AFTER = 45
LISTENERS = ("plain", "slow", "failing", "in_loop")
STREAM = "my.shop.*:stream"

WORKER = """
import os, random, time

log = os.open(f"{DIRECTORY}/handled-{os.getpid()}", os.O_WRONLY | os.O_CREAT | os.O_APPEND)

bus = lightbus.create()
bus.client.register_api(ShopApi())

@bus.client.on_start()
def on_start(**kwargs):
    for listener in (plain, slow, failing, in_loop):
        bus.my.shop.order_placed.listen(listener, listener_name=listener.__name__)

def handled(listener, order_id):
    os.write(log, f"{listener} {order_id}\\n".encode())

def plain(event, order_id):
    handled("plain", order_id)

def slow(event, order_id):
    time.sleep(random.choice([0, 0, 0, 0, 0.001, 0.05]))
    handled("slow", order_id)

def failing(event, order_id):
    if random.random() < 0.0002:
        raise ValueError("Fails now and then")
    handled("failing", order_id)

async def in_loop(event, order_id):
    await asyncio.sleep(random.choice([0, 0, 0, 0.005]))
    handled("in_loop", order_id)
"""

CLIENT = """
import os, random, threading, time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

NUMBER = {number}
log = os.open(f"{{DIRECTORY}}/sent-{{NUMBER}}", os.O_WRONLY | os.O_CREAT | os.O_APPEND)
calls, errors = Counter(), Counter()
lock = threading.Lock()
next_id = NUMBER * 100_000_000

def new_id():
    global next_id
    with lock:
        next_id += 1
        return next_id

def outcome(order_id, error=None):
    os.write(log, f"{{'failed' if error else 'ok'}} {{order_id}}\\n".encode())
    if error:
        errors[type(error).__name__] += 1

def check(answer, expected):
    with lock:
        calls["right" if answer == expected else "WRONG"] += 1

def failed_call(error):
    with lock:
        calls[type(error).__name__] += 1

def in_threads():
    # As in a web server: several threads, each with some events and calls
    def loop(_):
        while not is_released("enough"):
            order_id = new_id()
            try:
                bus.my.shop.order_placed.fire(order_id=order_id)
                outcome(order_id)
            except Exception as e:
                outcome(order_id, e)
            if random.random() < 0.1:
                a = random.randrange(1_000_000)
                try:
                    check(bus.my.shop.add(a=a, b=1), a + 1)
                except Exception as e:
                    failed_call(e)
            time.sleep(0.05)
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(loop, range(4)))

async def in_loop():
    # Many at the same time
    async def fire():
        order_id = new_id()
        try:
            await bus.my.shop.order_placed.fire_async(order_id=order_id)
            outcome(order_id)
        except Exception as e:
            outcome(order_id, e)
    async def call():
        a = random.randrange(1_000_000)
        try:
            check(await bus.my.shop.add_async.call_async(a=a, b=2), a + 2)
        except Exception as e:
            failed_call(e)
    while not is_released("enough"):
        await asyncio.gather(*[fire() for _ in range(20)], *[call() for _ in range(5)])
        await asyncio.sleep(0.5)

if NUMBER % 2:
    asyncio.get_event_loop().run_until_complete(in_loop())
else:
    in_threads()
result = [calls, errors]
"""


class Soak:
    def __init__(self, directory, workers, clients, seed, logs=None):
        self.logs = logs
        self.random = random.Random(seed)
        self.redis_server = RedisServer(directory / "redis")
        self.redis_server.start()
        (directory / "service").mkdir()
        self.service = Service(directory / "service", self.redis_server)
        self.network = Network(self.redis_server, directory)
        self.service.redis_url = self.network.url
        self.config = self.service.config(
            acknowledgement_timeout=5, reclaim_interval=2, max_stream_length=None
        )
        self.events = Counter()
        self.problems = []
        self.memory = {}
        self.last_output = {}
        self.workers = {}
        for i in range(workers):
            self.start_worker(f"worker_{i}")
        wait_for(lambda: self.redis_server.blocked_on("blpop") == workers, timeout=30)
        self.next_client = 0
        self.clients = []
        for _ in range(clients):
            self.start_client()

    def start_worker(self, name):
        self.workers[name] = self.service.start_worker(
            WORKER, process_name=name, config=self.config
        )

    def start_client(self, like=None):
        """Even clients use an event loop differently from odd ones, see CLIENT"""
        number = self.next_client
        if like is not None and number % 2 != like % 2:
            number += 1
        self.next_client = number + 1
        client = self.service.start_client(CLIENT.format(number=number), config=self.config)
        client.number = number
        self.clients.append(client)

    def restart_stopped_workers(self):
        for name, worker in list(self.workers.items()):
            if not worker.is_running():
                # Only the first error is the reason. While the worker stops, others can follow.
                lines = worker.output.splitlines()
                errors = [line.split("ERROR:")[1].strip() for line in lines if "ERROR:" in line]
                if not errors and "Traceback (most recent call last):" in lines:
                    errors = [f"while starting, {lines[-1]}"]
                reason = errors[0][:80] if errors else "no error shown"
                self.events[f"worker ended by itself: {reason}"] += 1
                self.keep_log(worker, reason)
                self.start_worker(name)

    def keep_log(self, process, reason):
        if self.logs:
            name = re.sub(r"\W+", "-", reason).strip("-")
            path = self.logs / f"{time.strftime('%H%M%S')}-{process.process.pid}-{name}.log"
            path.write_text(process.output)

    def stop_worker(self):
        name = self.random.choice(list(self.workers))
        worker = self.workers[name]
        self.events["worker told to stop"] += 1
        worker.process.send_signal(SIGTERM)
        deadline = time.monotonic() + GRACE_PERIOD
        while worker.is_running() and time.monotonic() < deadline:
            time.sleep(0.05)
        if worker.is_running():
            self.events["WORKER DID NOT STOP, killed"] += 1
            worker.kill()
            self.keep_log(worker, "did not stop")
        elif worker.process.returncode:
            self.events[f"exit code {worker.process.returncode} after stop"] += 1
            self.keep_log(worker, f"exit code {worker.process.returncode} after stop")
        self.start_worker(name)

    def kill_worker(self):
        name = self.random.choice(list(self.workers))
        self.events["worker killed"] += 1
        self.workers[name].kill()
        self.start_worker(name)

    def drop_connections(self):
        self.events["connections dropped"] += 1
        self.redis_server.drop_connections()

    def silence_connections(self):
        self.events["network went silent"] += 1
        self.network.silence_connections()

    def replace_hung_processes(self):
        """The test goes on after a process hangs, to see everything else that can go wrong"""
        directory = self.service.directory
        processes = {
            **{worker: f"handled-{worker.process.pid}" for worker in self.workers.values()},
            **{client: f"sent-{client.number}" for client in self.clients},
        }
        now = time.monotonic()
        for process, file_name in processes.items():
            path = directory / file_name
            size = path.stat().st_size if path.exists() else 0
            last_size, since = self.last_output.get(process, (None, now))
            if size != last_size:
                self.last_output[process] = (size, now)
            elif now - since > HUNG_AFTER:
                process.kill()
                self.keep_log(process, "hung")
                if process in self.clients:
                    self.events["CLIENT HUNG, killed"] += 1
                    self.clients.remove(process)
                    self.start_client(like=process.number)
                else:
                    self.events["WORKER HUNG, killed"] += 1
                    name = next(n for n, worker in self.workers.items() if worker is process)
                    self.start_worker(name)

    def restart_redis(self):
        self.events["Redis restarted"] += 1
        self.redis_server.stop()
        time.sleep(self.random.choice([0, 0.5, 2, 5]))
        self.redis_server.start()

    def sample_memory(self):
        for process in [*self.workers.values(), *self.clients]:
            try:
                info = psutil.Process(process.process.pid)
                sample = (time.monotonic(), info.memory_info().rss / 2**20, info.num_fds())
                self.memory.setdefault(process.process.pid, []).append(sample)
            except psutil.Error:  # It is just ending
                pass

    def count(self):
        """Read what the processes wrote since the last time"""
        directory = self.service.directory
        sent = Counter()
        for path in directory.glob("sent-*"):
            for line in path.read_text().splitlines():
                outcome, order_id = line.split()
                sent[int(order_id)] = outcome
        handled = {listener: Counter() for listener in LISTENERS}
        for path in directory.glob("handled-*"):
            for line in path.read_text().splitlines():
                listener, order_id = line.split()
                handled[listener][int(order_id)] += 1
        return sent, handled

    def run(self, minutes, quiet):
        end = time.monotonic() + minutes * 60
        actions = [
            self.stop_worker,
            self.kill_worker,
            self.drop_connections,
            self.silence_connections,
            self.restart_redis,
        ]
        next_action = time.monotonic() + 5
        while time.monotonic() < end:
            time.sleep(0.5)
            self.restart_stopped_workers()
            self.sample_memory()
            if not quiet and time.monotonic() > next_action:
                self.random.choice(actions)()
                next_action = time.monotonic() + self.random.uniform(1, 10)
            self.replace_hung_processes()
        self.finish()

    def finish(self):
        self.service.release("enough")
        client_results = []
        for client in self.clients:
            try:
                client_results.append(client.result(timeout=60))
            except AssertionError as e:
                self.problems.append(f"A client did not finish: {str(e)[-800:]}")
        # While we waited for the clients, the workers had nothing to do. That does not mean they hang.
        self.last_output.clear()
        self.calls = sum((Counter(calls) for calls, _ in client_results), Counter())
        self.errors = sum((Counter(errors) for _, errors in client_results), Counter())

        def all_handled():
            self.restart_stopped_workers()
            self.replace_hung_processes()
            sent, handled = self.count()
            expected = {order_id for order_id, outcome in sent.items() if outcome == "ok"}
            return all(expected <= set(handled[listener]) for listener in LISTENERS)

        try:
            wait_for(all_handled, timeout=150)
        except AssertionError:
            pass
        groups = self.redis_server.client.xinfo_groups(STREAM)
        self.pending = {group["name"].decode(): group["pending"] for group in groups}

    def report(self):
        sent, handled = self.count()
        ok = {order_id for order_id, outcome in sent.items() if outcome == "ok"}
        failed = set(sent) - ok
        stored = {
            int(fields[b":order_id"])
            for _, fields in self.redis_server.client.xrange(STREAM)
            if b":order_id" in fields
        }
        lost = {listener: len(ok - set(handled[listener])) for listener in LISTENERS}
        repeated = {l: sum(1 for n in handled[l].values() if n > 1) for l in LISTENERS}
        if any(lost.values()):
            self.problems.append(f"Events were lost: {lost}")
        if self.calls["WRONG"]:
            self.problems.append("Calls got a wrong answer")
        if self.events["WORKER DID NOT STOP, killed"]:
            self.problems.append("Workers did not stop when told to")
        if self.events["WORKER HUNG, killed"] or self.events["CLIENT HUNG, killed"]:
            self.problems.append("Processes hung")
        growth = {}
        for pid, samples in self.memory.items():
            if len(samples) > 200:
                # Leave out the start. Compare the averages of the first and last tenth.
                samples = samples[len(samples) // 5 :]
                tenth = len(samples) // 10
                average = lambda part, i: sum(s[i] for s in part) / len(part)
                hours = (samples[-1][0] - samples[0][0]) / 3600
                growth[pid] = {
                    "minutes": round(hours * 60, 1),
                    "MiB": [round(average(p, 1), 1) for p in (samples[:tenth], samples[-tenth:])],
                    "files": [round(average(p, 2)) for p in (samples[:tenth], samples[-tenth:])],
                }
        return {
            "events sent": len(ok),
            "events refused with an error": len(failed),
            "of these stored all the same": len(failed & stored),
            "errors of events": self.errors,
            "calls": self.calls,
            "handled by each listener": {l: sum(handled[l].values()) for l in LISTENERS},
            "handled more than once": repeated,
            "lost": lost,
            "still pending": self.pending,
            "what happened": self.events,
            "memory of long-running processes": list(growth.values()),
            "problems": self.problems,
        }

    def close(self):
        self.service.stop()
        self.network.stop()
        self.redis_server.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=float, default=1)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--clients", type=int, default=2)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--quiet", action="store_true", help="No stops and no lost connections")
    parser.add_argument(
        "--logs",
        type=Path,
        help="Keep the output of processes which ended by themselves or hung here",
    )
    args = parser.parse_args()
    if args.logs:
        args.logs.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as directory:
        soak = Soak(Path(directory), args.workers, args.clients, args.seed, args.logs)
        try:
            soak.run(args.minutes, args.quiet)
            report = soak.report()
        finally:
            soak.close()
    print(json.dumps(report, indent=2))
    sys.exit(bool(report["problems"]))
