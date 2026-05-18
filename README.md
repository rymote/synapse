<div align="center">
    <a href="https://github.com/rymote/synapse"><img src="https://github.com/rymote/synapse/blob/master/.github/rymote-synapse-cover.png" alt="rymote/synapse" /></a>
</div>
<br />

<div align="center">
  Rymote.Synapse - Layered event bus for .NET with clustering, durable AtLeastOnce, and pluggable transports
</div>

<div align="center">
  <sub>
    Brought to you by
    <a href="https://github.com/jovanivanovic">@jovanivanovic</a>,
    <a href="https://github.com/rymote">@rymote</a>
  </sub>
</div>

## Overview

Rymote.Synapse is a layered, strongly-typed event bus for .NET 10. It scales from a single in-process publisher/subscriber up to a full-mesh cluster spanning multiple nodes with durable at-least-once delivery, partition-key sticky routing, and pluggable membership providers (static seed list, Redis, Kubernetes, UDP gossip).

The bus is split into small, focused packages so consumers pay only for what they use. A single-process workload pulls in `Abstractions` + `Core` + a serializer. Adding clustering layers on `Net`, `Cluster`, and a membership provider. Adding durability layers on a persistence backend. Each layer is independently testable and replaceable — the abstractions live in `Rymote.Synapse.Abstractions` and every implementation hangs off them.

Dispatch is policy-driven: `Synchronous` for request/response-style awaits, `FireAndForget` for best-effort fanout, and `AtLeastOnce` for source-side log retention with per-subscriber cursors. Policies are configured per-type, so the same bus can carry a mix of semantics.

## Features

- **Layered packages** — pick what you need: in-process bus, network transport, clustering, durability, framework integration.
- **Strongly-typed events** — handlers are generic on payload type; no string contracts at the consumer level.
- **Three dispatch policies** — `Synchronous` (await delivery), `FireAndForget` (best-effort), `AtLeastOnce` (log-backed, redelivers on reconnect).
- **Full-mesh clustering** — deterministic initiator selection, reconnect with exponential backoff + jitter, dead-peer detection.
- **Subscription propagation** — local subscriptions are broadcast to peers; new connections receive a snapshot.
- **Partition-key routing** — Rendezvous Hashing (HRW) gives sticky routing across the live peer set.
- **Pluggable persistence** — in-memory for development, segment-based file log with group-commit fsync for production.
- **mTLS transports** — TCP+TLS and QUIC, both with mutual certificate authentication.
- **Multiple membership providers** — static seed list, Redis pub/sub, Kubernetes Endpoints watch, UDP gossip-lite.
- **OpenTelemetry-compatible instrumentation** — `ActivitySource` + `Meter` ready for OTel, zero external dependencies.
- **First-class ASP.NET Core integration** — `IHostedService` lifecycle, health endpoint, HTTP-trigger publish.
- **Dead-letter routing** — handler failures and dead-peer pending envelopes route to a configurable DLR.

## Projects

### Core

| Package | Description |
|---|---|
| [Rymote.Synapse.Abstractions](./Rymote.Synapse.Abstractions/README.md) | Interfaces and value types: `ISynapseBus`, `IMessageLog`, `IMembershipProvider`, `Envelope<T>`, `NodeIdentity`, `LogPosition`, dispatch policies. No logic. |
| [Rymote.Synapse.Core](./Rymote.Synapse.Core/README.md) | In-process bus, subscription registry, dispatcher factory, failure policies, dead-letter router, DI registration. |
| [Rymote.Synapse.Serialization.MessagePack](./Rymote.Synapse.Serialization.MessagePack/README.md) | MessagePack-backed `ISerializer` + `IEnvelopeCodec`. |

### Persistence

| Package | Description |
|---|---|
| [Rymote.Synapse.Persistence.Memory](./Rymote.Synapse.Persistence.Memory/README.md) | In-memory `IMessageLog` for development and AtLeastOnce-in-process tests. |
| [Rymote.Synapse.Persistence.File](./Rymote.Synapse.Persistence.File/README.md) | Disk-backed segment log with group-commit fsync, ack-driven compaction, and crash-recovery tail truncation. |

### Network

| Package | Description |
|---|---|
| [Rymote.Synapse.Net](./Rymote.Synapse.Net/README.md) | TCP+TLS and QUIC transports with mTLS handshake, multiplexed streams, and length-prefixed framing. |

### Clustering

| Package | Description |
|---|---|
| [Rymote.Synapse.Cluster](./Rymote.Synapse.Cluster/README.md) | Full-mesh peer connections, subscription propagation, interest table, partition-key routing, per-peer AtLeastOnce dispatcher with dead-peer DLR drain. |
| [Rymote.Synapse.Cluster.Static](./Rymote.Synapse.Cluster.Static/README.md) | Static seed-list `IMembershipProvider`. |
| [Rymote.Synapse.Cluster.Redis](./Rymote.Synapse.Cluster.Redis/README.md) | Redis-backed `IMembershipProvider`: per-node heartbeat key + pub/sub for membership change events. |
| [Rymote.Synapse.Cluster.Kubernetes](./Rymote.Synapse.Cluster.Kubernetes/README.md) | Kubernetes headless-Service endpoint watcher as `IMembershipProvider`. |
| [Rymote.Synapse.Cluster.Gossip](./Rymote.Synapse.Cluster.Gossip/README.md) | UDP gossip-lite `IMembershipProvider` with Alive/Suspect/Dead transitions. |

### Integration

| Package | Description |
|---|---|
| [Rymote.Synapse.AspNetCore](./Rymote.Synapse.AspNetCore/README.md) | `IHostedService` for cluster lifecycle, `MapSynapseHealth()`, `MapSynapsePublish<T>()` endpoint extensions. |
| [Rymote.Synapse.Diagnostics](./Rymote.Synapse.Diagnostics/README.md) | OpenTelemetry-compatible `ActivitySource` + `Meter` instrumentation. Zero external dependencies. |

## Installation

```bash
# Minimum for in-process pub/sub
dotnet add package Rymote.Synapse.Core
dotnet add package Rymote.Synapse.Serialization.MessagePack

# For AtLeastOnce in-process
dotnet add package Rymote.Synapse.Persistence.Memory

# For durable AtLeastOnce across restarts
dotnet add package Rymote.Synapse.Persistence.File

# For multi-node clustering
dotnet add package Rymote.Synapse.Net
dotnet add package Rymote.Synapse.Cluster
dotnet add package Rymote.Synapse.Cluster.Static   # or .Redis / .Kubernetes / .Gossip

# For ASP.NET Core hosts
dotnet add package Rymote.Synapse.AspNetCore
dotnet add package Rymote.Synapse.Diagnostics
```

## Examples

### In-process pub/sub

```csharp
using Microsoft.Extensions.DependencyInjection;
using Rymote.Synapse;
using Rymote.Synapse.Configuration;
using Rymote.Synapse.Dispatch;

ServiceCollection services = new();
services.AddLogging();

services.AddSynapse()
    .UseMessagePackSerialization()
    .ConfigureMessageType<OrderPlaced>(type =>
        type.Dispatch = new DispatchPolicy.Synchronous());

ServiceProvider provider = services.BuildServiceProvider();
provider.ActivateSynapse();

ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

using Subscription subscription = bus.Subscribe<OrderPlaced>(async (envelope, context, cancellationToken) =>
{
    Console.WriteLine($"Got order {envelope.Payload.OrderId}");
});

await bus.PublishAsync(new OrderPlaced(orderId: "ord-42"));
```

### Two-node cluster

```csharp
services.AddSynapse(options => options.NodeIdentity = NodeIdentity.NewIdentity())
    .UseMessagePackSerialization()
    .UseMemoryPersistence()
    .UseTcpTransport(tcp =>
    {
        tcp.ServerCertificate = serverCertificate;
        tcp.ClientCertificate = clientCertificate;
        tcp.CertificateValidationCallback = ValidatePeer;
    })
    .UseStaticMembership(membership =>
    {
        membership.SelfIdentity = thisNode;
        membership.SelfEndPoint = new IPEndPoint(IPAddress.Any, 8443);
        membership.Peers = [
            new StaticPeerDescriptor(otherNode, new IPEndPoint(otherNodeIp, 8443)),
        ];
    })
    .UseCluster();

services.AddSynapseHosted();   // ASP.NET Core: hosts the cluster lifecycle
```

Publish on any node; any peer that subscribed to the event type receives it. Add `options.PartitionKey = orderId` for sticky routing across the live peer set.

### Durable AtLeastOnce across restarts

```csharp
services.AddSynapse()
    .UseMessagePackSerialization()
    .UseFilePersistence(file =>
    {
        file.DataDirectory = "/var/lib/synapse/log";
        file.SegmentSizeBytes = 128L * 1024 * 1024;
    })
    .ConfigureMessageType<OrderPlaced>(type =>
        type.Dispatch = new DispatchPolicy.AtLeastOnce());
```

`PublishAsync` returns only after the envelope is fsync'd to disk via group commit. After a crash, the log replays from the last acknowledged position; handlers see at-least-once delivery (idempotency is the consumer's responsibility).

## Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                          ISynapseBus                                 │
│  PublishAsync<T>, Subscribe<T>, ConfigureMessageType<T>              │
└─────────────────────────────────┬────────────────────────────────────┘
                                  │
              ┌───────────────────┴────────────────────┐
              ▼                                        ▼
   ┌────────────────────┐                  ┌──────────────────────┐
   │  Local dispatch    │                  │   IClusterRouter     │
   │  (per-type policy) │                  │  (NoOp or Cluster)   │
   └─────────┬──────────┘                  └──────────┬───────────┘
             │                                        │
             ▼                                        ▼
   ┌────────────────────┐                  ┌──────────────────────┐
   │  IMessageLog       │                  │  PeerXxxDispatcher   │
   │  (Memory / File)   │                  │  per (peer, type)    │
   └────────────────────┘                  └──────────┬───────────┘
                                                      │
                                                      ▼
                                           ┌──────────────────────┐
                                           │  IConnection (mTLS)  │
                                           │  TCP+TLS or QUIC     │
                                           └──────────┬───────────┘
                                                      │
                                                      ▼
                                           ┌──────────────────────┐
                                           │  IMembershipProvider │
                                           │  Static / Redis /    │
                                           │  Kubernetes / Gossip │
                                           └──────────────────────┘
```

Every layer above the bus is optional. A typical small service uses only the bus + serializer. A typical clustered service adds the bottom half on top.

## Dispatch policies

| Policy | Semantics | Backed by |
|---|---|---|
| `Synchronous` | `PublishAsync` awaits handler completion (and remote ack across the cluster). | Direct invocation; `PeerSynchronousDispatcher` + `ClusterAck` across the wire |
| `FireAndForget` | `PublishAsync` returns once enqueued. Handler failures are routed to DLR. | Local task scheduling; `PeerFireAndForgetDispatcher` across the wire |
| `AtLeastOnce` | `PublishAsync` returns once durable. Handlers retry on failure; redelivered after reconnect. Dead peers route pending envelopes to DLR. | `IMessageLog` + virtual subscriptions; `PeerAtLeastOnceDispatcher` per (peer, type) |

## Observability

`Rymote.Synapse.Diagnostics` exposes a single `ActivitySource` (`"Rymote.Synapse"`) and `Meter` (`"Rymote.Synapse"`). Wire them into OpenTelemetry like any other source:

```csharp
services.AddOpenTelemetry()
    .WithTracing(tracing => tracing.AddSource("Rymote.Synapse"))
    .WithMetrics(metrics => metrics.AddMeter("Rymote.Synapse"));
```

Spans cover `synapse.publish`, `synapse.handler`, `synapse.cluster.send`, `synapse.cluster.receive`. Counters cover publish counts and durations, handler outcomes, cluster send outcomes, dead-lettered envelopes per peer/type, and an observable gauge for peer connection state.

## Testing

The repository ships tests across unit, integration, and crash-recovery scenarios:

- **Unit tests** for codecs, framing, routing primitives, state machines, and configuration validation
- **Integration tests** for two-node clusters over TCP+TLS, subscription propagation, partition-key routing, file-log round-trips
- **Crash-recovery tests** for partial-write tail truncation, missing cursor recovery, lock contention, version mismatch
- **End-to-end tests** including a peer-disconnect/reconnect scenario backed by the file persistence layer

```bash
dotnet test -- --ignore-exit-code 8
```

## Support the project

If Synapse has helped you ship faster, please consider supporting ongoing development:

- [Patreon](https://www.patreon.com/rymote)
- [Open Collective](https://opencollective.com/rymote)

## License

This project is licensed under the BSD 3-Clause License — see [LICENSE.md](./LICENSE.md) for details.

## Support

- Issues: [GitHub Issues](https://github.com/rymote/synapse/issues)
- Discussions: [GitHub Discussions](https://github.com/rymote/synapse/discussions)
