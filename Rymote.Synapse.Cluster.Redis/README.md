# Rymote.Synapse.Cluster.Redis

Redis-backed `IMembershipProvider` for [Rymote.Synapse.Cluster](https://github.com/rymote/synapse).

## What it does

- Each node writes a Redis hash entry (`synapse:{cluster}:members:{guid}`) with its endpoint, heartbeat timestamp, and active subscriptions.
- A background heartbeat loop refreshes the TTL (default 15 s) every 5 s, ensuring stale nodes expire automatically.
- Nodes publish join / leave / subscription-change events on a Redis pub/sub channel (`synapse:{cluster}:membership-events`) so peers receive real-time membership updates via `IMembershipProvider.Changes`.
- On graceful shutdown, the node deletes its own hash key and publishes a leave event before disposing the connection.
- The `Members` collection is lazily populated by scanning `synapse:{cluster}:members:*` keys with a 1-second in-memory cache so hot-path reads don't hammer Redis.

## What it doesn't do

- Does not perform active health-checking of peers; peer liveness is inferred from Redis TTL expiry.
- Does not support clustered or Sentinel Redis configurations out of the box — any standard StackExchange.Redis `ConfigurationOptions` connection string works, but you must configure it yourself.

## Quickstart

```csharp
services.AddSynapse()
    .UseTcpTransport(...)
    .UseRedisMembership(membership =>
    {
        membership.ConfigurationString = "localhost:6379";
        membership.ClusterName = "production";
        membership.SelfIdentity = NodeIdentity.NewIdentity();
        membership.SelfEndPoint = new IPEndPoint(IPAddress.Loopback, 8443);
    })
    .UseCluster();
```

`AbortOnConnectFail` is forced to `false` so the bus starts up even when Redis is temporarily unavailable at launch.
