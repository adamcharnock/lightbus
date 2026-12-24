Events are defined as properties on your [API](apis.md) classes.
Events are useful when:

1. You need asynchronous communication between services
1. You wish to loosely-couple your services
1. You need a service to perform a task in the background

See [event considerations] in the explanations section for further
discussion.

**Events provide at-least-once delivery semantics.** A handler can get the same event again, for
example after a crash or a lost connection. Your event handlers should therefore be [idempotent].
See [at-least-once semantics] for the details.

## Defining events

You can define events using the `Event` class. For example,
you could define the following bus.py in your authenication service:

```python3
# auth_service/bus.py
from lightbus import Api, Event


class AuthApi(Api):
    user_created = Event(parameters=('username', 'email'))
    user_updated = Event(parameters=('username', 'new_email'))
    user_deleted = Event(parameters=('username', ))

    class Meta:
        name = 'auth'
```

## Firing events

You can fire events as follows:

```python3
# Anywhere in your code

# Import your project's bus instance
from bus import bus

bus.auth.user_created.fire(username='adam', email='adam@example.com')
```

If `fire()` raises an error because of the connection, the event may have been sent even so. If you
then fire it again, listeners may get both.

`fire()` gives up after the `event_fire_timeout` (see [configuration](configuration.md)). `fire_async()`
has no time limit of its own. If the connection dies without notice, it raises an error after about 30 seconds.
If you need a limit, use `asyncio.wait_for()`.

## Firing events (asynchronously)

You can also fire events asynchronously using asyncio:

```python3
# Anywhere in your code

# Import your project's bus instance
from bus import bus

await bus.auth.user_created.fire_async(
    username='adam',
    email='adam@example.com'
)
```

## Listening for events

Listening for events is typically a long-running background
activity, and is therefore dealt with by the `lightbus run`
command.

You can setup event listeners in your services' `bus` module
as follows:

```python3
# other_service/bus.py
import lightbus

bus = lightbus.create()
user_db = {}


def handle_created(event, username, email):
    user_db[username] = email
    print(user_db)


def handle_updated(event, username, new_email):
    user_db[username] = new_email
    print(user_db)


def handle_deleted(event, username):
    user_db.pop(username)
    print(user_db)


@bus.client.on_start()
def on_start(**kwargs):
    # Bus client has started up, so register our listeners

    bus.auth.user_created.listen(
        handle_created,
        listener_name="user_created"
    )
    bus.auth.user_updated.listen(
        handle_updated,
        listener_name="user_updated",
    )
    bus.auth.user_deleted.listen(
        handle_deleted,
        listener_name="user_deleted"
    )

```

A handler gets the event message as its first argument, and the event's parameters as keyword arguments.

Specifying `listener_name` is required in order to ensure 
each listener receives all events it is due.
See the [events explanation page] for further discussion.

---

You cannot have two listeners with the same name for the same API.
For example, this will **not** work (it will raise a `DuplicateListenerName` exception):

<!-- not run: shows an error -->
```python3
bus.competitor_prices.changed.listen(
    send_price_alerts,
    listener_name="price_listener",
)

### ERROR ##
# This will raise a DuplicateListenerName exception because  
# we have already created a listener named 'price_listener'
# on the 'competitor_prices' API (above).
bus.competitor_prices.changed.listen(
    update_prices,
    listener_name="price_listener",  # ⇠ DuplicateListenerName exception
)
```

This restriction only applies to listeners within the same service.

### Where a new listener starts

A listener which runs for the first time gets the events which are fired from then on. Use the `since`
option to start with earlier events:

```python3
from bus import bus

def handle_created(event, username, email):
    ...

bus.auth.user_created.listen(
    handle_created,
    listener_name="user_created",
    bus_options={"since": "0"},
)
```

Possible values are:

* `"$"` (default) – Only new events
* `"0"` – All events which are still in the stream
* A `datetime` – Events which were fired after this time
* The ID of a Redis stream message – Events after this one

This only matters at the first start. After that, the listener continues where it stopped.

!!! important "One value for `since`"

    `bus.client.listen_for_events()` can listen for several events at once, and takes `since` in its `options`.
    There `since` can also be a list, but its values are matched by position to the Redis streams, **not to
    the events**. By default all events of an API share one stream. So give one value for all, or
    use one listener per API.

### Adding an event to a running service

By default, all events of an API share one stream (see [stream_use]). A worker acknowledges the events in that
stream which its listener did not ask for. **So if you add an event to an existing listener, a worker which
still runs the old code can take the new event and drop it.** This can happen during a rolling deploy.

You can avoid this in one of these ways:

* First deploy the listeners everywhere, and only then the code which fires the new event.
* Stop all of the old workers before you start the new ones.
* Give the new event a listener of its own, with a new `listener_name`. It must have started before
  the event is first fired, or use `since` (see above). Do not rename the existing listener:
  during the deploy, old and new workers would both handle its other events.

### Errors in event listeners

By default, the Lightbus worker will exit if an event listener encounters an error. 
The event being handled will remain unacknowledged, and will be re-attempted 
after [acknowledgement_timeout] seconds.

If the worker is restarted under the same process name, then it re-attempts the event at once, before any
later ones. So if handling an event **always** fails, the listener will not get to the later events until you
fix the handler, or use `ACKNOWLEDGE_AND_LOG` (see below).

You can customise this behaviour by passing the `on_error` parameter to `listen()`.
Possible values are:

* `lightbus.OnError.SHUTDOWN` (Default) - Shutdown the Lightbus worker upon encountering an error
* `lightbus.OnError.ACKNOWLEDGE_AND_LOG` - Acknowledge erroring messages as being successfully processed,
  and log the error.

For example:

<!-- not run: shows two alternatives for one listener -->
```python3
# Taken from the above example

# Worker shutdown on error (the default)
bus.auth.user_created.listen(
    handle_created,
    listener_name="user_created",
    on_error=lightbus.OnError.SHUTDOWN,
)

# Or, log the error and acknowledge the message as being processed
bus.auth.user_created.listen(
    handle_created,
    listener_name="user_created",
    on_error=lightbus.OnError.ACKNOWLEDGE_AND_LOG,
)
```

## Listening for events (asynchronous handlers)

Event handlers may also be asynchronous. For example:

```python3
import lightbus
import asyncio

bus = lightbus.create()


# Asynchronous handlers can be used too
async def handle_created(event, username, email):
    await asyncio.sleep(0.1)
    print(f"Username {username} created")


@bus.client.on_start()
def on_start(**kwargs):
    # Bus client has started up, so register our listeners

    bus.auth.user_created.listen(
        handle_created,
        listener_name="user_created"
    )
```

!!! note "A note on threads"

    Asynchronous handlers will be executed 
    in the same thread as Lightbus, whereas synchronous handlers will be executed in 
    their own thread.

## Event handlers when a worker stops

When you stop a worker with a signal, it takes no new events, and then:

* It **waits for a synchronous handler** to finish, and acknowledges its event.
* It **interrupts an asynchronous handler** at the next `await`, which raises an `asyncio.CancelledError`.
  The event is not acknowledged, whatever the handler has done by then. **It will be handled again.**

If your asynchronous handler contains a step which must not be cut off half way, then shield it
from the interruption, and wait for it:

```python3
import asyncio

async def handle_order(event, order_id):
    step = asyncio.ensure_future(charge_and_record(order_id))
    try:
        await asyncio.shield(step)
    except asyncio.CancelledError:
        # The worker is stopping. Finish this step first.
        await step
        raise
```

The event will still be handled again, so your handler should be [idempotent].

A handler should not take longer than the time which your supervisor allows for a stop (30 seconds with
Kubernetes, for example), because the supervisor will then kill the worker.

If a worker stops because of an error, then it exits within a minute, even if a handler is still running.

## Type hints

See the [typing reference](typing.md).


[idempotent]: ../howto/write-idempotent-event-handlers.md
[at-least-once semantics]: ../explanation/events.md#at-least-once-semantics
[stream_use]: transport-configuration.md#stream_use
[event considerations]: ../explanation/events.md#considerations
[events explanation page]: ../explanation/events.md
[acknowledgement_timeout]: transport-configuration.md#acknowledgement_timeout
