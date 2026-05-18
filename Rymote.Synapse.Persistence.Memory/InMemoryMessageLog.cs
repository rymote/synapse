namespace Rymote.Synapse.Persistence.Memory;

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Rymote.Synapse;
using Rymote.Synapse.Persistence;

public sealed class InMemoryMessageLog : ITrackedMessageLog, IAsyncDisposable
{
    private readonly object _gate = new();
    private readonly SortedDictionary<ulong, LoggedEnvelope> _entries = new();
    private readonly Channel<byte> _appendSignal;
    private readonly int _maxLogSize;
    private readonly SemaphoreSlim _appendSlot;
    private long _nextPosition;
    private int _disposed;
    private readonly ConcurrentDictionary<SubscriptionId, ulong> _ackPositions = new();

    public InMemoryMessageLog(MemoryPersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _maxLogSize = options.MaxLogSize;
        _appendSlot = new SemaphoreSlim(_maxLogSize, _maxLogSize);
        _appendSignal = Channel.CreateBounded<byte>(new BoundedChannelOptions(1)
        {
            FullMode = BoundedChannelFullMode.DropWrite,
            SingleReader = false,
            SingleWriter = false,
            AllowSynchronousContinuations = false
        });
    }

    public async ValueTask<LogPosition> AppendAsync(
        EnvelopeHeader header,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
        ArgumentNullException.ThrowIfNull(header);

        await _appendSlot.WaitAsync(cancellationToken);

        LogPosition position;
        LoggedEnvelope loggedEnvelope;
        lock (_gate)
        {
            ulong rawPosition = (ulong)Interlocked.Increment(ref _nextPosition);
            position = new LogPosition(rawPosition);
            loggedEnvelope = new LoggedEnvelope(position, header, payload);
            _entries.Add(rawPosition, loggedEnvelope);
        }

        _ = _appendSignal.Writer.TryWrite(default);
        return position;
    }

    public async IAsyncEnumerable<LoggedEnvelope> ReadFromAsync(
        LogPosition cursor,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        ulong from = cursor.Value;

        while (true)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

            List<LoggedEnvelope> batch;
            lock (_gate)
            {
                batch = [];
                foreach (KeyValuePair<ulong, LoggedEnvelope> pair in _entries)
                {
                    if (pair.Key > from)
                    {
                        batch.Add(pair.Value);
                    }
                }
            }

            foreach (LoggedEnvelope envelope in batch)
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return envelope;
                from = envelope.Position.Value;
            }

            try
            {
                await _appendSignal.Reader.WaitToReadAsync(cancellationToken);
                _appendSignal.Reader.TryRead(out _);
            }
            catch (OperationCanceledException)
            {
                yield break;
            }
        }
    }

    public ValueTask AcknowledgeAsync(
        SubscriptionId subscription,
        LogPosition position,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

        _ackPositions.AddOrUpdate(
            subscription,
            position.Value,
            (_, existing) => Math.Max(existing, position.Value));

        EvictAcknowledged();
        return ValueTask.CompletedTask;
    }

    public LogPosition TrackSubscription(SubscriptionId subscriptionId)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

        ulong tipAtSubscribe = (ulong)Volatile.Read(ref _nextPosition);
        _ackPositions.TryAdd(subscriptionId, tipAtSubscribe);
        return new LogPosition(tipAtSubscribe);
    }

    public void UntrackSubscription(SubscriptionId subscriptionId)
    {
        if (Volatile.Read(ref _disposed) == 1)
        {
            return;
        }

        _ackPositions.TryRemove(subscriptionId, out _);
        EvictAcknowledged();
    }

    private void EvictAcknowledged()
    {
        if (_ackPositions.IsEmpty)
        {
            return;
        }

        ulong minimumAck = ulong.MaxValue;
        foreach (KeyValuePair<SubscriptionId, ulong> pair in _ackPositions)
        {
            if (pair.Value < minimumAck)
            {
                minimumAck = pair.Value;
            }
        }

        int evicted = 0;
        lock (_gate)
        {
            while (_entries.Count > 0)
            {
                ulong firstKey = default;
                foreach (ulong key in _entries.Keys)
                {
                    firstKey = key;
                    break;
                }
                if (firstKey > minimumAck)
                {
                    break;
                }
                _entries.Remove(firstKey);
                evicted++;
            }
        }

        if (evicted > 0 && Volatile.Read(ref _disposed) == 0)
        {
            _appendSlot.Release(evicted);
        }
    }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return ValueTask.CompletedTask;
        }

        _appendSignal.Writer.TryComplete();
        _appendSlot.Dispose();
        lock (_gate)
        {
            _entries.Clear();
        }
        _ackPositions.Clear();
        return ValueTask.CompletedTask;
    }
}
