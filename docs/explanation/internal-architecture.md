# Internal Architecture

Lightbus' internal workings are composed of:

* **The user-facing API**. This is provided by the `BusClient` class, which then makes use of the `EventClient` and
  `RpcResultClient` classes. This is a friendly API that issues helpful errors where appropriate. This also
  orchestrates system startup and shutdown.
* **The transports**. The `EventTransport`, `RpcTransport`, `ResultTransport` and `SchemaTransport` classes implement
  Lightbus functionality for a specific backend (e.g. Redis). The main transports shipped with Lightbus are the
  `RedisEventTransport`, `RedisRpcTransport`, `RedisResultTransport`, and `RedisSchemaTransport`.
* **The transport pools** stand between the two. A network connection only works in the event loop in which it was
  opened. A pool therefore gives each user a transport which belongs to the current event loop, and which nobody else
  is using at the time.

When you fire an event or call an RPC, the client gets a transport from the pool, and waits until the transport is done.
If something goes wrong, the error is raised where you fired the event or called the RPC.
