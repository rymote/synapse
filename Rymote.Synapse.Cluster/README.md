# Rymote.Synapse.Cluster

Cross-node clustering for [Rymote.Synapse](https://github.com/rymote/synapse). Builds on `Rymote.Synapse.Net` (transports) to deliver events across multi-node deployments.

## What it provides

- Full-mesh peer connections with deterministic initiator selection (lower `NodeIdentity` initiates).
- Reconnect state machine with exponential backoff and jitter; configurable timeout to declare a peer dead.
- Subscription propagation: local subscriptions broadcast to peers; new peer connections receive a full subscription snapshot.
- Interest table for routing: per-peer interest tracked, partition-key sticky routing via rendezvous (HRW) hashing.
- Cluster-aware `PublishAsync`: dispatches locally AND to interested peers.
- All three dispatch policies work across the cluster:
  - `Synchronous`: publisher awaits remote ack-after-handle.
  - `FireAndForget`: send-and-forget on the wire.
  - `AtLeastOnce`: source-side log retention with per-peer cursors and cluster acks; redelivery on reconnect.
- DI extension: `.UseCluster(...)`.

## What it doesn't do (yet)

- Gossip / Redis / Kubernetes membership providers — separate packages.
- Durable cluster state across restarts — all in-memory; future `Persistence.File` slice.
- Bandwidth throttling or QoS classes.

## Quickstart

```csharp
services.AddSynapse(options => options.NodeIdentity = NodeIdentity.NewIdentity())
    .UseMessagePackSerialization()
    .UseMemoryPersistence()
    .UseTcpTransport(tcp => { /* mTLS certs */ })
    .UseStaticMembership(membership =>
    {
        membership.SelfIdentity = ...;
        membership.SelfEndPoint = new IPEndPoint(IPAddress.Loopback, 8443);
        membership.Peers = [
            new(otherNodeIdentity, new IPEndPoint(IPAddress.Loopback, 8444)),
        ];
    })
    .UseCluster(cluster =>
    {
        cluster.MaxReconnectAttempts = 20;
        cluster.AtLeastOnceAckTimeout = TimeSpan.FromMinutes(2);
    })
    .AddHandler<OrderEventsHandler>();
```

Publish on any node; interested subscribers on any cluster node receive the event.

For partition-key sticky routing:
```csharp
await bus.PublishAsync(
    new OrderEvent(orderId),
    options: new PublishOptions { PartitionKey = orderId.ToString() });
```
Same `PartitionKey` always routes to the same interested node.
