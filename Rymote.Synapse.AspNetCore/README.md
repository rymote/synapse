# Rymote.Synapse.AspNetCore

ASP.NET Core integration for [Rymote.Synapse](https://github.com/rymote/synapse).

Provides:
- `IHostedService` that starts/stops the Synapse cluster as part of the ASP.NET Core application lifecycle.
- A `/synapse/health` endpoint that reports peer connectivity status.
- A generic HTTP publish endpoint for triggering event publishes via HTTP POST.

## Installation

```
dotnet add package Rymote.Synapse.AspNetCore
```

## Quickstart

```csharp
WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

// Register Synapse
builder.Services
    .AddSynapse(options => options.NodeIdentity = NodeIdentity.NewIdentity())
    .UseMessagePackSerialization()
    .UseMemoryPersistence()
    .UseTcpTransport(...)
    .UseStaticMembership(...)
    .UseCluster(...);

// Register the hosted service — cluster starts/stops with the host
builder.Services.AddSynapseHosted();

WebApplication app = builder.Build();

// Health endpoint: GET /synapse/health
app.MapSynapseHealth();

// Optional: HTTP-triggered publish for MyEvent payloads
app.MapSynapsePublish<MyEvent>("/events/my-event");

app.Run();
```

## Hosted Service

`AddSynapseHosted()` registers a `SynapseClusterHostedService` that:
- On host start: calls `ClusterManager.StartAsync`, establishing peer connections.
- On host stop: calls `ClusterManager.DisposeAsync`, tearing down all connections cleanly.

If `UseCluster()` was not called, the service is a no-op (it logs a debug message and returns).

## Health Endpoint

`app.MapSynapseHealth(pattern = "/synapse/health")` exposes a `GET` endpoint returning JSON:

```json
{
  "self_identity": "00000000000000000000000000000001",
  "peer_count": 2,
  "peers": [
    { "identity": "00000000000000000000000000000002", "state": "connected" },
    { "identity": "00000000000000000000000000000003", "state": "reconnecting" }
  ],
  "status": "degraded"
}
```

Status values and HTTP codes:

| Status     | Meaning                                         | HTTP code |
|------------|-------------------------------------------------|-----------|
| `healthy`  | All peers connected/connecting, or no peers     | 200       |
| `degraded` | Any peer is reconnecting or disconnected        | 200       |
| `unhealthy`| Any peer is declared dead                       | 503       |

## Publish Endpoint

`app.MapSynapsePublish<TPayload>(pattern)` maps a `POST` handler that:
- Deserializes the JSON request body to `TPayload`.
- Publishes via `ISynapseBus.PublishAsync`.
- Returns `202 Accepted` on success, `400 Bad Request` if deserialization fails.

This is useful for webhook integrations and integration testing.
