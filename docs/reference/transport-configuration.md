# Transport configuration

Lightbus ships with built-in support for Redis. This is provided by the following transports:

* An event transport – sends and consumes events
* An RPC transport – sends and consumes RPC calls
* A result transport – sends and receives RPC results
* A schema transport – stores and retrieves the [bus schema](../explanation/schema.md)

{!docs/includes/note-configuration-auto-complete.md!}

## Complete configuration example

```yaml
apis:

  # Catch-all api config
  default:
    # API config options go here (see configuration reference)
    
    # Per-transport configuration
    event_transport:
      redis:
        url: "redis://redis_host:6379/0"
        batch_size: 10
        reclaim_batch_size: 100
        serializer: "lightbus.serializers.ByFieldMessageSerializer"
        deserializer: "lightbus.serializers.ByFieldMessageDeserializer"
        acknowledgement_timeout: 60
        reclaim_interval: 60
        max_stream_length: 100000
        stream_use: "per_api"
        consumption_restart_delay: 5
        consumer_ttl: 2592000
        send_retry_timeout: 0

    rpc_transport:
      redis:
        url: "redis://redis_host:6379/0"
        batch_size: 10
        serializer: "lightbus.serializers.BlobMessageSerializer"
        deserializer: "lightbus.serializers.BlobMessageDeserializer"
        rpc_timeout: 5
        rpc_retry_delay: 1
        consumption_restart_delay: 5

    result_transport:
      redis:
        url: "redis://redis_host:6379/0"
        serializer: "lightbus.serializers.BlobMessageSerializer"
        deserializer: "lightbus.serializers.BlobMessageDeserializer"
        result_ttl: 60
  
  # Can respecify the above config for specific APIs 
  # if customisation is needed.
  marketing.analytics:
    event_transport:
      redis:
        url: "redis://other_redis_host:6379/0"

# The schema transport is the same for all APIs, so its configuration is in the bus section
bus:
  schema:
    transport:
      redis:
        url: "redis://redis_host:6379/0"
```

## Redis Event Transport configuration

### `url`

*Type: `str`, default: `redis://127.0.0.1:6379/0`*

The connection string for the redis server. Format is:

    redis://host:port/db_number
    redis://:password@host:port/db_number

Use `rediss://` for an encrypted connection. A user name in the URL is ignored.

If [Redis Sentinel](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/) watches over your servers,
then give the addresses of the Sentinels, and the name which they use for the primary:

    redis+sentinel://:password@sentinel-1:26379,sentinel-2:26379,sentinel-3:26379/db_number?primary=name

See [Redis Sentinel](#redis-sentinel) below.

### `connection_parameters`

*Type: `dict`*

Further options for the connection to Redis:

* `maxsize` (default: `100`) – The maximum number of connections in the pool. Each event listener needs one
* `timeout` – How many seconds to wait for a connection to be made. No limit by default
* `password`, `db` and `ssl` (`true` or `false`) – Only used if the `url` does not contain them


### `service_name`

*Type: `str`, default: the service name of the bus*

Used instead of the [service name](configuration.md#2-service-level-configuration) for listeners of this API.

### `consumer_name`

*Type: `str`, default: the process name of the bus*

Used instead of the [process name](configuration.md#2-service-level-configuration) for listeners of this API.

### `batch_size`

*Type: `int`, default: `10`* 

The maximum number of messages to be fetched at one time. A higher value will reduce overhead 
for large volumes of messages. 

However, should a worker die then the processing of the fetched 
messages will be delayed by `acknowledgement_timeout`. In this case those messages will be 
processed out-of-order.

### `reclaim_batch_size`

*Type: `int`, default: ten times the `batch_size`*

The maximum number of messages to be fetched at one time *when reclaiming timed out messages*.

### `serializer`

*Type: `str`, default: `lightbus.serializers.ByFieldMessageSerializer`* 

The serializer to be used in converting the lightbus message into a bus-appropriate format.

### `deserializer`

*Type: `str`, default: `lightbus.serializers.ByFieldMessageDeserializer`* 

The deserializer to be used in converting the lightbus message into a bus-appropriate format.

### `acknowledgement_timeout`

*Type: `float`, default: `60.0`, seconds* 

Any message not processed within `acknowledgement_timeout` seconds will be assumed to have failed and 
will therefore be reclaimed by another Lightbus worker. This is typically caused by a Lightbus worker 
exiting ungracefully.

!!! important "Long running events"
    
    You will need to modify this if you have event handlers which take a long time to execute. 
    This value must exceed the length of time it takes any event to be processed. If it does not, then
    another worker will process the event again. Events are fetched in batches of up to `batch_size`, and
    the time counts for the whole batch.

    Also keep it well above 10 seconds. A worker needs about that long to notice a connection which has died
    without notice, and to acknowledge its events over a new one.

### `reclaim_interval`

*Type: `float`, default is the value of `acknowledgement_timeout`, in seconds* 

How often should each Lightbus client attempt to reclaim events?

When an error occurs in a Lightbus worker then it may die while still holding a claim over events. 
Other Lightbus workers therefore periodically check for any events which have timed out 
(see `acknowledgement_timeout`) and attempt to reclaim any events found. Reclaimed 
events are then processed and acknowledged as normal. 

### `max_stream_length`

*Type: `int`, default: `100_000`* 

Streams will be trimmed to roughly the given length. Set to `null` for no limit.

The oldest events are removed first, even if a listener has not received them yet. So choose a value which
leaves enough room for the time that a listener may be behind.

### `stream_use`

*Type: `str`, default: `per_api`* 

How should Redis streams be created? There are two options:

* `per_api` – One stream for an entire API.
* `per_event` – One stream for each event on an API

Setting this to `per_api` will ensure event listeners receive all events on an api in order. 
However, all events for the API will be received even if not needed (Lightbus will discard these 
unwanted events before passing them to your event handler). This will consume unnecessary resources 
if an API contains high-volume events which your listener does not care for. Also see
[adding an event to a running service](events.md#adding-an-event-to-a-running-service).

Setting this to `per_event` will ensure that Lightbus only receives the needed events, but 
messages will only be ordered for an individual event.

### `consumption_restart_delay`

*Type: `int`, default: `5`, seconds* 

Roughly how long to wait before attempting to reconnect after losing the connection to Redis.

The first wait is up to this long. If Redis stays away, the waits grow to up to six times this long.
Each one is a random part of that, so that not all of your workers reconnect at the same moment.
Lightbus logs a warning at each attempt.

### `consumer_ttl`

*Type: `int`, default: `2_592_000`, seconds* 

How long to wait before cleaning up inactive consumers. Default is 30 days. A consumer group without
any consumers is deleted too.

A worker does this once it has been connected to Redis for five minutes (or for this long, if that is
less). Right after a failover, the new Redis server does not know yet which consumers are active. Set
this to `0` to never clean up.

### `send_retry_timeout`

*Type: `float`, default: `0`, seconds* 

For how long to try again if an event could not be sent. By default, `fire()` and `fire_async()` raise the error at once.

Lightbus only tries again if the event has certainly not arrived: there was no connection to Redis, or Redis refused 
the event because it is a replica or still loads its data. If the connection is lost before the answer comes, the event 
may have arrived. Then the error is raised as always, as listeners could otherwise get the event twice.

The caller waits for as long. So 15 seconds suit workers and scheduled jobs, but a web process which waits for that long 
may fail its health check. There, use less than the health check allows.

`fire()` also never takes longer than the `event_fire_timeout` of the [API config], so raise that too. `fire_async()` has 
no limit of its own: if Redis stops answering but its connections stay open, it waits until Redis is back. This option does 
not change that, as the event may have arrived. If you need a limit, use `asyncio.wait_for()`.

## Redis Sentinel

With a `redis+sentinel://` URL, Lightbus asks a Sentinel for the address of the primary each time it opens a connection. 
So it finds the new primary after a failover. This works for all of the Redis transports. The same applies to Valkey.

* List all of your Sentinels, or use a name which leads to all of them. If one does not answer within a second,
  Lightbus asks the next one
* The password in the URL is for Redis. It is not sent to the Sentinels, which must answer 
  `SENTINEL GET-MASTER-ADDR-BY-NAME` without a password
* Lightbus must be able to reach the primary at the address which the Sentinels give
* Lightbus only uses the primary, and never reads from a replica. It makes sure with the command `ROLE`, so your access
  rules must allow it
* `timeout` is 5 seconds by default. Here it also limits how long Redis may take for its first answer
* For IPv6, use names. A list of addresses such as `[::1]:26379` is not supported
* Encrypted connections are not supported together with Sentinel

During a failover, a worker logs warnings and tries again until there is a new primary. Firing an event or calling an RPC 
raises an error in the meantime. The first attempt after the failover may also fail.

To fire events during a failover without an error, let Lightbus try again for longer than a failover takes. 
That is the `down-after-milliseconds` of your Sentinels and a few seconds more. For example, for workers and scheduled jobs:

```yaml
apis:
  default:
    event_fire_timeout: 20
    event_transport:
      redis:
        url: "redis+sentinel://:password@sentinel-1:26379,sentinel-2:26379/0?primary=name"
        send_retry_timeout: 15
```

An event which was on its way when the primary died still raises an error, as it may have arrived. So does the first event
or call of a process which starts during a failover, as it loads the schema first.

!!! important "A failover can lose the latest events"

    Redis copies events to its replicas shortly after it has accepted them. If the primary dies in between, then the 
    latest events are lost, and events which were acknowledged in that moment may be handled a second time. So write
    [idempotent event handlers](../howto/write-idempotent-event-handlers.md).

    Many more can be lost if the primary only stood still, or was cut off from its replicas. It then still accepts events
    until it learns that it has been replaced, and drops them. To limit this, set `min-replicas-to-write 1` and
    `min-replicas-max-lag 5` in the configuration of Redis. The primary then refuses to write once no replica has answered
    for 5 seconds. Firing an event raises an error in this case, and workers wait and try again. Before you set this, move
    every process which uses the bus to Lightbus 1.4 or later: the workers of earlier versions stop when Redis refuses to
    write.

    The same is true for RPCs: a call can be lost, and then its caller gets a timeout. Or a worker has taken the call, but
    the new primary does not know that yet, and the call is executed a second time.

## Redis RPC Transport configuration

### `url`

*Type: `str`, default: `redis://127.0.0.1:6379/0`*

The connection string for the redis server. See the [event transport](#url) for the format.

### `connection_parameters`

*Type: `dict`*

See the [event transport](#connection_parameters).

### `batch_size`

*Type: `int`, default: `10`* 

The maximum number of messages to be fetched at one time. A higher value will reduce overhead 
for large volumes of messages. 

### `serializer`

*Type: `str`, default: `lightbus.serializers.BlobMessageSerializer`* 

The serializer to be used in converting the lightbus message into a bus-appropriate format.

### `deserializer`

*Type: `str`, default: `lightbus.serializers.BlobMessageDeserializer`* 

The deserializer to be used in converting the lightbus message into a bus-appropriate format.

### `rpc_timeout`

*Type: `int`, default: `5`, seconds*

Workers drop a call which has waited for longer than this, unless its caller is still waiting.

To set how long the caller waits for the result, use the `rpc_timeout` of the [API config]. You
normally do not need this one.

### `rpc_retry_delay`

*Type: `int`, default: `1`, seconds* 

How long to wait before trying again if Redis did not accept a call, for example because it is still 
loading its data. There are up to three attempts. If there is no connection to Redis then the call fails at 
once. A call which may have arrived is never sent again.

### `consumption_restart_delay`

*Type: `int`, default: `5`, seconds* 

Roughly how long to wait before attempting to reconnect after losing the connection to Redis.

The first wait is up to this long. If Redis stays away, the waits grow to up to six times this long.
Each one is a random part of that, so that not all of your workers reconnect at the same moment.
Lightbus logs a warning at each attempt.

## Redis Result Transport configuration


### `url`

*Type: `str`, default: `redis://127.0.0.1:6379/0`*

The connection string for the redis server. See the [event transport](#url) for the format.

### `connection_parameters`

*Type: `dict`*

See the [event transport](#connection_parameters).

### `serializer`

*Type: `str`, default: `lightbus.serializers.BlobMessageSerializer`* 

The serializer to be used in converting the lightbus message into a bus-appropriate format.

### `deserializer`

*Type: `str`, default: `lightbus.serializers.BlobMessageDeserializer`* 

The deserializer to be used in converting the lightbus message into a bus-appropriate format.

### `result_ttl`

*Type: `int`, default: `60`, seconds*

How long a result stays in Redis if the caller does not fetch it.

### `rpc_timeout`

*Type: `int`, default: `5`, seconds*

Has no effect. Use the `rpc_timeout` of the [API config].

## Redis Schema Transport configuration

### `url`

*Type: `str`, default: `redis://127.0.0.1:6379/0`*

The connection string for the redis server. See the [event transport](#url) for the format.

### `connection_parameters`

*Type: `dict`*

See the [event transport](#connection_parameters).


[API config]: configuration.md#api-config
