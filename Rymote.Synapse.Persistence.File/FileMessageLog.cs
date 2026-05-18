using System.Buffers;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Persistence.File.Internal;

namespace Rymote.Synapse.Persistence.File;

internal sealed partial class FileMessageLog : ITrackedMessageLog, IAsyncDisposable
{
    private readonly FileMessageLogOptions _options;
    private readonly LockFile _lockFile;
    private readonly Guid _instanceId;
    private readonly SegmentDirectory _segmentDirectory;
    private readonly TailNotifier _tailNotifier;
    private readonly WriteCoalescer _writeCoalescer;
    private readonly CursorStore _cursorStore;
    private readonly ILogger<FileMessageLog> _logger;
    private int _stateValue = (int)FileMessageLogState.Open;
#pragma warning disable CS0649 // field reserved for fault propagation; assigned externally or in future slice
    private Exception? _faultReason;
#pragma warning restore CS0649

    private FileMessageLog(
        FileMessageLogOptions options,
        LockFile lockFile,
        Guid instanceId,
        SegmentDirectory segmentDirectory,
        TailNotifier tailNotifier,
        WriteCoalescer writeCoalescer,
        CursorStore cursorStore,
        ILogger<FileMessageLog> logger)
    {
        _options = options;
        _lockFile = lockFile;
        _instanceId = instanceId;
        _segmentDirectory = segmentDirectory;
        _tailNotifier = tailNotifier;
        _writeCoalescer = writeCoalescer;
        _cursorStore = cursorStore;
        _logger = logger;
    }

    private FileMessageLogState State
    {
        get => (FileMessageLogState)Volatile.Read(ref _stateValue);
        set => Volatile.Write(ref _stateValue, (int)value);
    }

    public Guid InstanceId => _instanceId;

    public static async Task<FileMessageLog> OpenAsync(
        FileMessageLogOptions options,
        ILoggerFactory loggerFactory)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(loggerFactory);
        ArgumentException.ThrowIfNullOrEmpty(options.DataDirectory);

        if (options.CreateDirectoryIfMissing)
        {
            Directory.CreateDirectory(options.DataDirectory);
        }

        Guid instanceId = ManifestFile.CreateIfMissing(options.DataDirectory);
        LockFile lockFile = LockFile.Acquire(options.DataDirectory);

        SegmentDirectory segmentDirectory = new(options.DataDirectory);
        RecoveryProcedure.ValidateAndTruncateTail(
            segmentDirectory, loggerFactory.CreateLogger<RecoveryProcedure>());

        TailNotifier tailNotifier = new();
        WriteCoalescer writeCoalescer = WriteCoalescer.Open(
            options, segmentDirectory, tailNotifier, loggerFactory.CreateLogger<WriteCoalescer>());
        CursorStore cursorStore = await CursorStore.OpenAsync(
            options, loggerFactory.CreateLogger<CursorStore>()).ConfigureAwait(false);

        FileMessageLog log = new(
            options,
            lockFile,
            instanceId,
            segmentDirectory,
            tailNotifier,
            writeCoalescer,
            cursorStore,
            loggerFactory.CreateLogger<FileMessageLog>());

        if (segmentDirectory.SegmentIds.Count > 0)
        {
            uint tailSegmentId = segmentDirectory.SegmentIds[^1];
            uint tailOffset = (uint)writeCoalescer.ActiveSegmentOffset;
            tailNotifier.Publish(SegmentDirectory.EncodeLogPosition(tailSegmentId, tailOffset));
        }

        return log;
    }

    public async ValueTask<LogPosition> AppendAsync(
        EnvelopeHeader header,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken)
    {
        EnsureOpen();
        ArgumentNullException.ThrowIfNull(header);

        LoggedEnvelopeRecord record = new()
        {
            Header = header,
            PayloadBytes = payload.ToArray(),
            AppendedAtTicks = DateTimeOffset.UtcNow.UtcTicks
        };

        ArrayBufferWriter<byte> writer = new();
        RecordCodec.Encode(record, writer);
        byte[] encoded = writer.WrittenMemory.ToArray();

        if (encoded.Length > _options.MaxRecordSizeBytes)
        {
            throw new LogStorageException(
                $"Encoded record size {encoded.Length} exceeds MaxRecordSizeBytes {_options.MaxRecordSizeBytes}.");
        }

        return await _writeCoalescer.AppendAsync(encoded, cancellationToken).ConfigureAwait(false);
    }

    public async IAsyncEnumerable<LoggedEnvelope> ReadFromAsync(
        LogPosition cursor,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        EnsureOpen();

        LogPosition position = cursor;
        while (!cancellationToken.IsCancellationRequested)
        {
            (uint segmentId, uint offsetInSegment) = SegmentDirectory.DecodeLogPosition(position);
            IReadOnlyList<uint> segmentIds = _segmentDirectory.SegmentIds;

            bool yieldedThisIteration = false;
            foreach (uint candidateId in segmentIds)
            {
                if (candidateId < segmentId) continue;
                long startOffset = candidateId == segmentId ? offsetInSegment : 0L;

                using SegmentFile segment = SegmentFile.OpenForRead(
                    candidateId, _segmentDirectory.PathForSegment(candidateId));
                foreach ((LoggedEnvelopeRecord recordData, long recordOffset, int recordSize) in segment.ReadFromWithOffsets(startOffset))
                {
                    LogPosition recordPosition = SegmentDirectory.EncodeLogPosition(
                        candidateId, (uint)recordOffset);
                    yield return new LoggedEnvelope(
                        recordPosition,
                        recordData.Header,
                        recordData.PayloadBytes);
                    position = SegmentDirectory.EncodeLogPosition(
                        candidateId, (uint)(recordOffset + recordSize));
                    yieldedThisIteration = true;
                }
            }

            if (!yieldedThisIteration)
            {
                await _tailNotifier
                    .WaitAsync(position, cancellationToken)
                    .ConfigureAwait(false);
            }
        }
    }

    public ValueTask AcknowledgeAsync(
        SubscriptionId subscription,
        LogPosition position,
        CancellationToken cancellationToken)
    {
        EnsureOpen();
        _cursorStore.UpdateCursor(subscription, position);
        _segmentDirectory.DeleteSealedAckedSegments(
            _cursorStore.MinimumTrackedCursor,
            activeSegmentId: _writeCoalescer.ActiveSegmentId);
        return ValueTask.CompletedTask;
    }

    public LogPosition TrackSubscription(SubscriptionId subscriptionId)
    {
        EnsureOpen();
        return _cursorStore.TrackSubscription(subscriptionId);
    }

    public void UntrackSubscription(SubscriptionId subscriptionId)
    {
        EnsureOpen();
        _cursorStore.UntrackSubscription(subscriptionId);
    }

    public async ValueTask DisposeAsync()
    {
        if (State == FileMessageLogState.Disposed) return;
        State = FileMessageLogState.Disposed;

#pragma warning disable CA1031 // intentional broad catch during disposal: continue cleaning up other components
        try { await _writeCoalescer.DisposeAsync().ConfigureAwait(false); }
        catch (Exception writeCoalescerFailure) { LogDisposeFailure(_logger, writeCoalescerFailure, "WriteCoalescer"); }
        try { await _cursorStore.DisposeAsync().ConfigureAwait(false); }
        catch (Exception cursorStoreFailure) { LogDisposeFailure(_logger, cursorStoreFailure, "CursorStore"); }
#pragma warning restore CA1031

        _lockFile.Dispose();
    }

    private void EnsureOpen()
    {
        FileMessageLogState state = State;
        ObjectDisposedException.ThrowIf(state == FileMessageLogState.Disposed, this);
        if (state == FileMessageLogState.Faulted)
        {
            throw new LogStorageException(
                "FileMessageLog is in a faulted state.",
                _faultReason ?? new InvalidOperationException("Unknown fault."));
        }
    }

    [LoggerMessage(EventId = 9401, Level = LogLevel.Error,
        Message = "Failure while disposing component '{Component}'.")]
    private static partial void LogDisposeFailure(ILogger logger, Exception exception, string component);
}
