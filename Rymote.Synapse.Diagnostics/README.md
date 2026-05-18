# Rymote.Synapse.Diagnostics

OpenTelemetry-compatible `ActivitySource` and `Meter` instrumentation for Rymote.Synapse.

Zero external dependencies. Consumers wire to OTel via:

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing.AddSource("Rymote.Synapse"))
    .WithMetrics(metrics => metrics.AddMeter("Rymote.Synapse"));
```
