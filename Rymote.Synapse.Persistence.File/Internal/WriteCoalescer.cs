using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Persistence;

namespace Rymote.Synapse.Persistence.File.Internal;

internal sealed partial class WriteCoalescer : IAsyncDisposable
{
    private readonly FileMessageLogOptions _options;
    private readonly SegmentDirectory _segmentDirectory;
    private readonly TailNotifier _tailNotifier;
    private readonly ILogger<WriteCoalescer> _logger;
    private readonly Channel<PendingWrite> _pendingChannel;
    private readonly CancellationTokenSource _runLifetime = new();
    private readonly Task _runLoop;
    private SegmentFile _activeSegment;
    private uint _activeSegmentId;
    private int _disposed;

    private WriteCoalescer(
        FileMessageLogOptions options,
        SegmentDirectory segmentDirectory,
        TailNotifier tailNotifier,
        SegmentFile initialActiveSegment,
        uint initialActiveSegmentId,
        ILogger<WriteCoalescer> logger)
    {
        _options = options;
        _segmentDirectory = segmentDirectory;
        _tailNotifier = tailNotifier;
        _logger = logger;
        _activeSegment = initialActiveSegment;
        _activeSegmentId = initialActiveSegmentId;
        _pendingChannel = Channel.CreateUnbounded<PendingWrite>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false
        });
        _runLoop = Task.Run(() => RunLoopAsync(_runLifetime.Token), _runLifetime.Token);
    }

    public uint ActiveSegmentId => _activeSegmentId;
    public long ActiveSegmentOffset => _activeSegment.CurrentOffset;

    public static WriteCoalescer Open(
        FileMessageLogOptions options,
        SegmentDirectory segmentDirectory,
        TailNotifier tailNotifier,
        ILogger<WriteCoalescer> logger)
    {
        IReadOnlyList<uint> existing = segmentDirectory.SegmentIds;
        uint activeId;
        SegmentFile activeSegment;
        if (existing.Count == 0)
        {
            activeId = segmentDirectory.AllocateNextSegmentId();
            activeSegment = SegmentFile.Create(activeId, segmentDirectory.PathForSegment(activeId));
        }
        else
        {
            activeId = existing[^1];
            activeSegment = SegmentFile.OpenForAppend(activeId, segmentDirectory.PathForSegment(activeId));
        }
        return new WriteCoalescer(options, segmentDirectory, tailNotifier, activeSegment, activeId, logger);
    }

    public async ValueTask<LogPosition> AppendAsync(byte[] encodedRecord, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

        TaskCompletionSource<LogPosition> completion =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        PendingWrite pending = new() { EncodedBytes = encodedRecord, Completion = completion };

        if (!_pendingChannel.Writer.TryWrite(pending))
        {
            await _pendingChannel.Writer.WriteAsync(pending, cancellationToken).ConfigureAwait(false);
        }

        return await completion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;

        _pendingChannel.Writer.TryComplete();
        await _runLifetime.CancelAsync().ConfigureAwait(false);
        try { await _runLoop.ConfigureAwait(false); } catch (OperationCanceledException) { }

        try
        {
            _activeSegment.Flush();
            _activeSegment.Dispose();
        }
#pragma warning disable CA1031 // intentional broad catch: keep dispose safe, surface via logging
        catch (Exception flushFailure)
        {
            LogFinalFlushFailed(_logger, flushFailure);
        }
#pragma warning restore CA1031

        _runLifetime.Dispose();
    }

    private async Task RunLoopAsync(CancellationToken cancellationToken)
    {
        ChannelReader<PendingWrite> reader = _pendingChannel.Reader;
        List<PendingWrite> batch = new(capacity: _options.WriteCoalescingMaxBatchSize);

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                bool hasItem;
                try
                {
                    hasItem = await reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) { break; }

                if (!hasItem) break;

                batch.Clear();
                while (batch.Count < _options.WriteCoalescingMaxBatchSize && reader.TryRead(out PendingWrite? item))
                {
                    batch.Add(item);
                }
                if (batch.Count == 0)
                {
                    continue;
                }

                LogPosition lastWritten = ProcessBatch(batch);
                _tailNotifier.Publish(lastWritten);
            }
        }
#pragma warning disable CA1031 // intentional broad catch: keep coalescer alive / surface via logging
        catch (Exception loopFailure)
        {
            LogRunLoopFailed(_logger, loopFailure);
            FaultPendingItems(batch, loopFailure);
            while (reader.TryRead(out PendingWrite? remaining))
            {
                remaining.Completion.TrySetException(loopFailure);
            }
        }
#pragma warning restore CA1031
    }

    private LogPosition ProcessBatch(List<PendingWrite> batch)
    {
        LogPosition lastPosition = new(0);
        foreach (PendingWrite write in batch)
        {
            int recordSize = write.EncodedBytes.Length;
            if (_activeSegment.CurrentOffset + recordSize > _options.SegmentSizeBytes
                && _activeSegment.CurrentOffset > 0)
            {
                RollActiveSegment();
            }

            long offsetBeforeWrite = _activeSegment.CurrentOffset;
            _activeSegment.Append(write.EncodedBytes);
            LogPosition assigned = SegmentDirectory.EncodeLogPosition(
                _activeSegmentId, (uint)offsetBeforeWrite);
            write.Completion.TrySetResult(assigned);
            lastPosition = assigned;
        }

        _activeSegment.Flush();
        return lastPosition;
    }

    private void RollActiveSegment()
    {
        _activeSegment.Flush();
        _activeSegment.Dispose();

        uint nextId = _segmentDirectory.AllocateNextSegmentId();
        _activeSegment = SegmentFile.Create(nextId, _segmentDirectory.PathForSegment(nextId));
        _activeSegmentId = nextId;
    }

    private static void FaultPendingItems(List<PendingWrite> batch, Exception failure)
    {
        foreach (PendingWrite write in batch)
        {
            write.Completion.TrySetException(failure);
        }
    }

    [LoggerMessage(EventId = 9201, Level = LogLevel.Error,
        Message = "WriteCoalescer run loop terminated unexpectedly.")]
    private static partial void LogRunLoopFailed(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 9202, Level = LogLevel.Error,
        Message = "WriteCoalescer final flush during dispose failed.")]
    private static partial void LogFinalFlushFailed(ILogger logger, Exception exception);
}
