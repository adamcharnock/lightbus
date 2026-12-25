# Lightbus Changelog

## 1.4.0

* Enhancement: Support for Redis Sentinel. Use a URL such as
  `redis+sentinel://:password@sentinel-1:26379,sentinel-2:26379/0?primary=name`, and Lightbus finds the
  new primary after a failover
* Enhancement: The Redis event transport has the new option `send_retry_timeout`. With it, firing an
  event tries again for a while if the event has certainly not arrived, as during a failover
* Bug: All workers stopped when Redis refused to write because it was missing its replicas (see
  `min-replicas-to-write` in the documentation of Redis). They now wait and try again. Workers and
  clients also open a new connection then, as a failover may have replaced this server
* Bug: After a failover, a starting worker could delete the consumer groups of living ones on streams
  which had received no event for `consumer_ttl` (30 days). A worker now cleans up only once it has been
  connected for five minutes, and no longer at its start. So a service which comes back after more than
  `consumer_ttl` now receives the events which it has missed, unless another worker has already cleaned
  up its consumer group
* Bug: With Python before 3.12, a worker did not stop if it was told to in the very moment in which it
  had loaded the schemas or received the result of an RPC
* Bug: The event loops of threads which had ended were never closed. A program which used the bus in several
  threads could print `ValueError: Invalid file descriptor: -1` when it ended
* Known limits of Redis Sentinel: Redis confirms an event before its replicas have it. So events which were
  confirmed in the last moment before a primary fails can be lost. Set `min-replicas-to-write` only once every
  worker and client uses 1.4 or later

## 1.3.0

* Enhancement: Python 3.10 to 3.14 now supported
* Breaking: Python 3.7 & 3.8 no longer supported
* Bug: A worker told to stop (SIGTERM or SIGINT) while a plain function was handling an event carried
  on for ever. It now lets the function finish, and stops
* Bug: Plain (not async) `on_stop` and `after_worker_stopped` hooks did not run, and the worker
  stopped with exit code 1
* Lightbus now uses the maintained `redis` package (4.6 or later) in place of its own copy of
  `aioredis`. The configuration stays the same. Some details differ in Python code:
    * Errors of the connection are now those of `redis`, such as `redis.exceptions.ConnectionError`
      in place of `ConnectionClosedError`, and `redis.exceptions.ResponseError` in place of
      `ReplyError`. A refused connection still raises `ConnectionRefusedError`
    * A `redis_pool` given to a transport must be a `redis.asyncio.Redis` or
      `redis.asyncio.ConnectionPool`
    * Of the `connection_parameters`, `minsize` no longer has an effect, and `encoding`, `parser`,
      `loop`, `pool_cls` and `connection_cls` are gone
* Bug: A pending event which Redis had already deleted from the stream stopped the worker at its
  next start
* Bug: The Redis user name and password were shown in log messages and in errors about the
  configuration
* `lightbus inspect --json-path` now uses the `jsonpath-ng` package, and reports an invalid query.
  Python expressions within a query are no longer supported
* Bug: `lightbus inspect`:
    * Wildcards in `--api` and `--event`, numbers in `--json-path`, and `--version` did not work
    * `--follow` showed events again and again
    * After an interrupted run, later runs left out older events. After a change of the Redis server,
      they showed events of the former one. The cache now has new files; you can delete the old ones
      in `~/.lightbus/inspect_cache`
    * With `stream_use: per_event`, nothing was shown without `--event`
    * `--show-casting` failed
* Bug: `lightbus.create()` ignored `service_name` and `process_name`, also those of the command line,
  if it was given a configuration. **Check this before you upgrade a service which does so**: its
  listeners get a new consumer group if the service name changes, and a new group only receives new
  events. To keep the old group, pass the name which the configuration has
* Bug: Values and type hints which stopped the worker, or were refused, without need:
    * A text which is no date, or no base64, for a parameter with the type hint `datetime` or `bytes`.
      As with other types, it is now passed on as it is, with a warning
    * `Tuple[int, ...]`, and `None` for a `Dict` within a dataclass
    * A type hint which only type checkers can resolve, and listeners which are a `functools.partial`
      or another object which can be called
    * Dataclasses with a property, or with a field which has `init=False`
    * Decimals such as `Decimal("0.00000000")`, which are now sent without an exponent
    * Default values such as an `Enum`, `Decimal` or `datetime`
* Rework of the internals. An event or RPC now goes directly to its transport, in place of through
  internal queues. This is what you may notice:
    * An error is raised where the event was fired or the RPC was called, once, and nowhere else.
      Previously it could be raised by a later call, by another task, or not at all
    * An async handler which catches an error of `fire_async()` or `call_async()` keeps its worker
      alive. If nobody catches the error, then the `on_error` setting of the listener decides, as
      before
    * If firing an event fails within an async handler, the event which the handler was working on is
      no longer lost
    * If you cancel `fire_async()`, for example with a timeout, the event may or may not be sent
    * The `after_event_sent` hook no longer runs if the event could not be sent
    * `rpc_timeout` limits the whole call, including the sending. Sending always has at least a second
    * `EventDock`, `RpcResultDock`, the commands, `BusClient.raise_errors()`, and the tools to mock
      internal queues in `lightbus.utilities.testing` are gone. `BusMocker` stays
* Starting and stopping a worker. This is what you may notice:
    * When a worker stops, it first ends the work in hand and takes no more, and only then runs the
      `on_stop` hooks. Previously, events and RPCs were still handled while the hooks ran. A hook can
      therefore no longer call an RPC of its own worker
    * An async handler which is interrupted because the worker stops cannot keep the worker from
      stopping, even if it catches the `CancelledError`. Its event is handled again
    * After an error, the worker exits within a minute. Previously, a function which hung kept the
      process alive, although it did no more work
    * A signal during the start stops the worker at once, with the exit code 0. The `on_stop` hooks
      only run if the start was completed
    * If `on_stop` or a handler fails while the worker stops, the connections are still closed
* Bug: A listener ended in silence, while its worker lived on, if an async handler raised a
  `CancelledError`, or on Python 3.11 and before, if a handler raised a `StopIteration`. These are now
  errors like any other. More generally, a worker now exits if any part of it ends without reason
* Bug: An async handler behind a decorator, or an object with an async `__call__()`, never ran, and its
  events were acknowledged
* All threads now use the same bus client, in place of one for each thread. Each thread still has its
  own connections. This is what you may notice:
    * `bus.client.close()` closes the connections of the current thread, as before. If you use the bus
      in that thread afterwards, you get a `TransportPoolIsClosed` in place of a `TimeoutError`
    * Listeners, hooks and background tasks can be registered in any thread. Previously, those of
      other threads were accepted and never ran. As in the main thread, it is now an error to use the
      name of a listener twice, or to add a listener once the worker has started
    * `bus.client.request_shutdown()` works in every thread
    * `BusMocker` also mocks what other threads send
    * Several buses in one thread are now separate. Previously, the last one was used for all
    * `ThreadLocalClientProxy` and `thread_cleanup()` are gone. `bus.client.disable_proxy()` does
      nothing
* Bug: Hooks failed with a `ReferenceError` after a thread which had used the bus came to its end
* Schemas are loaded again when they are older than the `ttl` in the configuration, and before a
  message is refused. Previously a listener refused events with a parameter which was added while it
  was running
* A worker now survives every kind of trouble with the connection to Redis, and reconnects. Previously
  only waiting for events and RPCs did, and only after some errors. This is what you may notice:
    * The worker no longer stops if Redis is away while it acknowledges an event, reclaims events,
      sends the result of an RPC, or renews its schemas. The same goes for an address which cannot be
      found for a moment, and for a failover. A refused password still stops the worker
    * After a failover, clients recover too. Only the first attempt to send something may fail
    * If a connection dies without notice, the worker finds out within about 10 seconds. Previously it
      waited for ever. A large batch of events may take longer to arrive
    * The delay between attempts grows, and is random. Each attempt logs a warning
* Bug: RPCs:
    * A call could be executed twice if the connection to Redis was lost. It is now sent once, and the
      caller waits for the result
    * A worker dropped a call which had waited for longer than the `rpc_timeout` of the transport, even
      if its caller was still waiting. It now also logs a warning when it drops a call
    * `bus_options={"timeout": ...}` had no effect beyond 1.5 times the `rpc_timeout` in the
      configuration, unless the call was async
    * A busy worker which was told to stop lost about every second time a call which it had just taken.
      Its caller got a timeout
    * If the result could not be sent, for example because it had the wrong type, then the worker
      stopped, and the caller got a timeout. Now the caller gets the error, and the worker goes on
* Bug: `listen()` ignored its `on_error` parameter, so a listener with `ACKNOWLEDGE_AND_LOG` still
  stopped the worker. Only `bus.client.listen_for_events()` respected it
* Bug: With `ACKNOWLEDGE_AND_LOG`, a plain (not async) listener logged a `TypeError` for each event, and
  held up the whole worker while it ran. It now runs in a thread, as other plain listeners do
* Bug: These documented options had no effect: `features` of `lightbus.create()`, and `rpc_retry_delay`
  in the configuration of the RPC transport. `validate_response()` checked the parameters in place of
  the response. `lightbus run` replaced the features set by `bus.client.set_features()`
* Newer versions of `python-dateutil` can now be used, and `pyyaml` must be 5.4 or later
* A worker no longer handles an event a second time because its own handler took longer than
  `acknowledgement_timeout`. Another worker still does
* Bug: A starting worker removed the consumer group of a living one which had received no event for
  `consumer_ttl` (30 days), and that worker stopped. The living one needs the new version for this
* Bug: At the first start of a service with many listeners, one could remove the new consumer group of
  another, and the worker stopped
* Bug: Each event or RPC which timed out left a connection to Redis open for ever
* Bug: A worker with a dictionary in the configuration of its transports did not close its connections
* Bug: `BusMocker` failed after about 250 uses in one process, and a mocker within another one
  disabled the outer one
* Bug: The bus can be used with `asyncio.run()` more than once, and after a process was forked. Each
  event loop now has its own connections
* Bug: `lightbus run --schema` stored the schemas of the file in Redis, over those of other services
* Bug: A listener for events of several APIs also received events of the same name which it had asked for
  only in another of its APIs
* A listener for `*` with `stream_use: per_event`, which receives nothing, now logs a warning
* Bug: An invalid item in a list gave a `TypeError` in place of a `ValidationError`
* Bug: `Dict[str, int]` and similar type hints no longer log a warning with the whole value each time
* Bug: `event.datetime` and `history()` failed for stream IDs with a large second part
* The unused `lightbus.utilities.singledispatch` and `async_tools.delayed_startup()` are gone
* References in a JSON schema must be to the schema itself, or to a standard JSON schema
* Bug: With Python 3.13 and later, a value for a parameter with the type hint `Decimal` arrived as a
  string
* Known problem: With Python before 3.12, a worker may very rarely not stop when it is told to. It then
  runs until it is killed, as after the grace period of Kubernetes. Version 1.4.0 repairs this

## 1.2.0

* Updating @uses_django_db helper to use django's built-in db connection cleaning up facilities. 
  This should more closely mirror Django's own internal request-based connection management
* Errors are now reported in a single log message. This should make error logging much more sane.
* Human name is now generated using the `random` builtin rather than `secret`, as this does not need to be crypt-secure
* Event firing sanity checking now correctly respects non-required parameters

## 1.1.1

* Now correctly creating schemas from custom classes with `@property` decorated methods

## 1.1.0

* Enhancement: Python 3.9 now supported

## 1.0.6

* Bug: Now showing the welcome message only once
* Enhancement: `TransportPool` now has a sensible `__str__()` implementation, which improves logging
* Bug: Prioritising use of the `__to_bus__()` method in schema creation. This ensures that
  schema generation and data deforming are now consistent

## 1.0.5

* Enhancement: An `EventMessage` is now returned when firing any event.

## 1.0.4

* Bug: `__from_bus__()` will now correctly operate upon non-mapping types

## 1.0.3

* Enhancement: Smarter schema generation for objects with` __to_bus__()` methods. 
  The return annotation of the `__to_bus__()` method will now be used for schema generation
* Bug: Fixing type hint on `cast_to_hint()` method definition
* Bug: Adjusting `inspect` command to ensure using the experimental option `--show-casting` doesn't 
  cause the whole command to explode

## 1.0.2

* Enhancement: Dates & datetimes will now be parsed from their string format using `dateutil` where available.
               This provides more flexible parsing of date formats.

## 1.0.1

* Bug: Scheduled tasks were not been executed as expected

## 1.0.0

* No changes since `0.11.0`, appears to be stable

## 0.11.0

* Lightbus should now behave sensibly in threaded environments

## 0.10.0

* Major refactoring to Lightbus' internals. Resolves a number of long standing issues.
  Lightbus now communicates internally using commands sent via queues.
* Python 3.8 now supported
* The `on_error` configuration parameter has been removed and replaced with an 
  `on_error` argument to `listen()`. [See docs](https://lightbus.org/reference/events/#errors-in-event-listeners)
* Standardised on 'worker' rather than 'server' in naming:
    * Renamed `server_started`, `server_started`, and `server_ping` 
      to `worker_started`, `worker_started`, and `worker_ping`
    * Renamed `LightbusServerError` to `LightbusWorkerError`
    * Renamed `BusClient.start_server()` to `BusClient.start_worker()`
    * Renamed `BusClient.stop_server()` to `BusClient.stop_worker()`
* More cases are now handled in Redis connection retrying (connection refused and Redis in LOADING state).
  These would previously result in an unhandled exception. 
* Added experimental `--validate` and `--show-casting` arguments to 
  [lightbus inspect](https://lightbus.org/reference/command-line-use/inspect/)

## 0.9.0 - Initial release

Changelog starts now
