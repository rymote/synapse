using Microsoft.Extensions.Logging;
using Rymote.Synapse.Persistence;

namespace Rymote.Synapse.Persistence.File.Internal;

internal sealed partial class RecoveryProcedure
{
    private RecoveryProcedure() { }

    public static void ValidateAndTruncateTail(SegmentDirectory directory, ILogger<RecoveryProcedure> logger)
    {
        IReadOnlyList<uint> segmentIds = directory.SegmentIds;
        if (segmentIds.Count == 0) return;

        uint activeSegmentId = segmentIds[^1];
        foreach (uint segmentId in segmentIds)
        {
            bool isActiveSegment = segmentId == activeSegmentId;
            ValidateSegment(directory, segmentId, isActiveSegment, logger);
        }
    }

    private static void ValidateSegment(
        SegmentDirectory directory,
        uint segmentId,
        bool isActiveSegment,
        ILogger logger)
    {
        string path = directory.PathForSegment(segmentId);
        long lastValidEnd = 0;
        long fileLength;
        RecordReadResult terminal;

        using (SegmentFile segment = SegmentFile.OpenForRead(segmentId, path))
        {
            foreach ((LoggedEnvelopeRecord _, long recordOffset, int recordSize) in segment.ReadFromWithOffsets(0))
            {
                lastValidEnd = recordOffset + recordSize;
            }
            fileLength = segment.CurrentOffset;
            terminal = segment.ProbeAt(lastValidEnd);
        }

        bool hasTrailingBytes = lastValidEnd < fileLength;

        if (!hasTrailingBytes)
        {
            return;
        }

        if (!isActiveSegment)
        {
            string corruptReason = terminal is RecordReadCorrupt sealedCorrupt
                ? sealedCorrupt.Reason
                : "Partial record write detected.";
            throw new LogStorageException(
                $"Sealed segment {segmentId} has corruption at offset {lastValidEnd}: {corruptReason}.");
        }

        if (terminal is RecordReadCorrupt activeCorrupt)
        {
            LogTailCorruptionDetected(logger, segmentId, activeCorrupt.Offset, activeCorrupt.Reason);
        }
        else
        {
            LogTailCorruptionDetected(logger, segmentId, lastValidEnd, "Partial record write detected.");
        }

        using SegmentFile truncatable = SegmentFile.OpenForAppend(segmentId, path);
        truncatable.TruncateTo(lastValidEnd);
        LogTailTruncated(logger, segmentId, lastValidEnd);
    }

    [LoggerMessage(EventId = 9301, Level = LogLevel.Warning,
        Message = "Tail segment {SegmentId} has corruption at offset {Offset}: {Reason}.")]
    private static partial void LogTailCorruptionDetected(
        ILogger logger,
        uint segmentId,
        long offset,
        string reason);

    [LoggerMessage(EventId = 9302, Level = LogLevel.Information,
        Message = "Tail segment {SegmentId} truncated to last valid offset {Length}.")]
    private static partial void LogTailTruncated(
        ILogger logger,
        uint segmentId,
        long length);
}
