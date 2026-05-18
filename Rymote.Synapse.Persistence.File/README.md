# Rymote.Synapse.Persistence.File

Disk-backed `IMessageLog` for [Rymote.Synapse](https://github.com/rymote/synapse). Enables `AtLeastOnce` semantics that survive process restarts.

## What it provides

- Segment-based append-only log on disk
- Group-commit fsync for write durability
- Ack-driven segment compaction — disk usage bounded by unacked backlog, not lifetime publish count
- Sidecar cursor file with periodic flush
- Single-writer per data directory (lock file enforced)
- Crash-recovery: tail truncation at corruption boundary on startup
- Pure .NET (no native dependencies)

## Quickstart

```csharp
services.AddSynapse(options => options.NodeIdentity = NodeIdentity.NewIdentity())
    .UseMessagePackSerialization()
    .UseFilePersistence(file =>
    {
        file.DataDirectory = "/var/lib/synapse/log";
        file.SegmentSizeBytes = 128L * 1024 * 1024;
        file.WriteCoalescingInterval = TimeSpan.FromMilliseconds(5);
        file.CursorFlushInterval = TimeSpan.FromMilliseconds(100);
    })
    .UseTcpTransport(...)
    .UseCluster();
```

## Durability semantics

- `PublishAsync` for `AtLeastOnce`-policy messages returns only after the record is on disk (fsync'd via group commit).
- Subscription cursors are flushed periodically (default every 100 ms); on crash the last interval's worth of acks may be lost, causing bounded redelivery — consistent with AtLeastOnce.
- A `LOCK` file is created at the data directory; a second process attempting to open the same directory throws `LogStorageException`.

## Tuning

| Option | Default | Notes |
|---|---|---|
| `SegmentSizeBytes` | 64 MiB | Smaller = more frequent rolls, faster compaction granularity; larger = fewer files. |
| `WriteCoalescingInterval` | 5 ms | Upper bound on publish latency under low load. |
| `WriteCoalescingMaxBatchSize` | 1024 | Cap on group-commit batch. |
| `CursorFlushInterval` | 100 ms | Trade-off between redelivery window and ack throughput. |
| `MaxRecordSizeBytes` | 16 MiB | Hard cap on individual envelope size. |

## What it doesn't do

- No multi-process writers — single-process per data directory.
- No replication — clustering provides cross-node redundancy.
- No format compatibility commitment across major versions.
- No queryable index — the log is a stream, not a database.
