# Rymote.Synapse.Core

Strongly-typed in-process event bus for .NET 10. Part of [Rymote.Synapse](https://github.com/rymote/synapse).

`Rymote.Synapse.Core` provides:

- An `ISynapseBus` you publish events to and subscribe handlers against.
- Three handler registration styles: delegate, `IEventHandler<TPayload>` classes resolved from DI, and methods marked `[SynapseHandler]` discovered by assembly scan.
- Per-message-type dispatch policy: `Synchronous` (handlers run on the publisher's task) or `FireAndForget` (handlers run on a per-subscription bounded channel reader).
- Per-subscription failure handling with retry / dead-letter / drop / rethrow decisions and pluggable backoff policies.
- Native .NET 10 observability via `System.Diagnostics.ActivitySource` (source `Rymote.Synapse`) and `System.Diagnostics.Metrics.Meter` (meter `Rymote.Synapse`).

`AtLeastOnce` dispatch requires `Rymote.Synapse.Persistence.*` (forthcoming). Clustered delivery requires `Rymote.Synapse.Net` and `Rymote.Synapse.Cluster` (forthcoming).

## Quickstart

```csharp
ServiceCollection services = new();
services.AddLogging();
services.AddScoped<OrderPlacedHandler>();

services.AddSynapse()
    .UseMessagePackSerialization()
    .ConfigureMessageType<OrderPlaced>(options => options.Dispatch = new DispatchPolicy.Synchronous())
    .AddHandler<OrderPlacedHandler>();

ServiceProvider provider = services.BuildServiceProvider();
provider.ActivateSynapse();

ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();
await bus.PublishAsync(new OrderPlaced(orderId: Guid.NewGuid(), amount: 19.99m));
```

See [the spec](https://github.com/rymote/synapse/blob/main/docs/superpowers/specs/2026-05-17-rymote-synapse-design.md) for the full architecture.
