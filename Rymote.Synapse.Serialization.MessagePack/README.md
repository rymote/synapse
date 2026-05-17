# Rymote.Synapse.Serialization.MessagePack

MessagePack codec for [Rymote.Synapse](https://github.com/rymote/synapse). Provides the canonical wire envelope and the default `ISerializer` implementation.

## What it does

- `MessagePackPayloadSerializer` — implements `ISerializer` over MessagePack-CSharp.
- `MessagePackEnvelopeCodec` — implements `IEnvelopeCodec`, encoding the Synapse wire envelope as a 2-element MessagePack array `[header_array, payload_bin]`. Forward-compatible: future schema additions appear as trailing array elements that older readers ignore.
- `UseMessagePackSerialization` — DI extension on `ISynapseBuilder` that registers both as singletons.

## Quickstart

```csharp
services.AddSynapse()
    .UseMessagePackSerialization();
```

Wire envelope layout:

```
[ header_array, payload_bin ]

header_array = [
    type_name : str,
    message_id : bin (16 bytes, Guid),
    timestamp_unix_ms : i64,
    correlation_id : bin (16 bytes) | nil,
    partition_key : str | nil,
    trace_parent : str | nil,
    trace_state : str | nil,
    headers : map<str, str>,
    dispatch_hint : u8,
    attempt : i32
]
```
