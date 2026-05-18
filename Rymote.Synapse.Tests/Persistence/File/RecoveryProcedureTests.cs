using System.Buffers;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Persistence.File.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Persistence.File;

public class RecoveryProcedureTests
{
    private static byte[] EncodeSampleRecord(string typeName = "Test/v1")
    {
        LoggedEnvelopeRecord record = new()
        {
            Header = new EnvelopeHeader
            {
                TypeName = typeName,
                MessageId = Guid.NewGuid(),
                Timestamp = DateTimeOffset.UtcNow,
                Headers = new Dictionary<string, string>(),
                DispatchHint = Rymote.Synapse.Dispatch.DispatchHint.AtLeastOnce,
                Attempt = 0
            },
            PayloadBytes = [42],
            AppendedAtTicks = DateTimeOffset.UtcNow.UtcTicks
        };
        ArrayBufferWriter<byte> writer = new();
        RecordCodec.Encode(record, writer);
        return writer.WrittenMemory.ToArray();
    }

    [Fact]
    public void ValidateAndTruncateTail_EmptyDirectory_NoOp()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        SegmentDirectory directory = new(tempDirectory.Path);
        RecoveryProcedure.ValidateAndTruncateTail(directory, NullLogger<RecoveryProcedure>.Instance);
    }

    [Fact]
    public void ValidateAndTruncateTail_PartialTailWrite_TruncatesAtCorruption()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        SegmentDirectory directory = new(tempDirectory.Path);
        uint segmentId = directory.AllocateNextSegmentId();
        string path = directory.PathForSegment(segmentId);

        byte[] firstRecord = EncodeSampleRecord("Good/v1");
        byte[] secondRecord = EncodeSampleRecord("Good/v1");

        using (SegmentFile segment = SegmentFile.Create(segmentId, path))
        {
            segment.Append(firstRecord);
            segment.Append(secondRecord);
            segment.Append([0, 1, 2, 3, 4, 5, 6]); // less than header size
            segment.Flush();
        }

        long lengthBeforeRecovery = new FileInfo(path).Length;
        RecoveryProcedure.ValidateAndTruncateTail(directory, NullLogger<RecoveryProcedure>.Instance);
        long lengthAfterRecovery = new FileInfo(path).Length;

        lengthAfterRecovery.ShouldBe(firstRecord.Length + secondRecord.Length);
        lengthAfterRecovery.ShouldBeLessThan(lengthBeforeRecovery);
    }

    [Fact]
    public void ValidateAndTruncateTail_CorruptCrc_TruncatesAtCorruption()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        SegmentDirectory directory = new(tempDirectory.Path);
        uint segmentId = directory.AllocateNextSegmentId();
        string path = directory.PathForSegment(segmentId);
        byte[] firstRecord = EncodeSampleRecord();
        byte[] secondRecord = EncodeSampleRecord();
        using (SegmentFile segment = SegmentFile.Create(segmentId, path))
        {
            segment.Append(firstRecord);
            segment.Append(secondRecord);
            segment.Flush();
        }

        using (FileStream stream = new(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None))
        {
            stream.Seek(-1, SeekOrigin.End);
            int existing = stream.ReadByte();
            stream.Seek(-1, SeekOrigin.End);
            stream.WriteByte((byte)(existing ^ 0xFF));
        }

        RecoveryProcedure.ValidateAndTruncateTail(directory, NullLogger<RecoveryProcedure>.Instance);
        new FileInfo(path).Length.ShouldBe(firstRecord.Length);
    }

    [Fact]
    public void ValidateAndTruncateTail_CorruptSealedSegment_Throws()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        SegmentDirectory directory = new(tempDirectory.Path);
        uint sealedId = directory.AllocateNextSegmentId();
        uint activeId = directory.AllocateNextSegmentId();
        string sealedPath = directory.PathForSegment(sealedId);
        string activePath = directory.PathForSegment(activeId);

        byte[] sealedRecord = EncodeSampleRecord();
        using (SegmentFile sealed1 = SegmentFile.Create(sealedId, sealedPath))
        {
            sealed1.Append(sealedRecord);
            sealed1.Flush();
        }
        using (SegmentFile active1 = SegmentFile.Create(activeId, activePath))
        {
            active1.Append(EncodeSampleRecord());
            active1.Flush();
        }

        using (FileStream stream = new(sealedPath, FileMode.Open, FileAccess.ReadWrite, FileShare.None))
        {
            stream.Seek(-1, SeekOrigin.End);
            int existing = stream.ReadByte();
            stream.Seek(-1, SeekOrigin.End);
            stream.WriteByte((byte)(existing ^ 0xFF));
        }

        Should.Throw<LogStorageException>(() =>
            RecoveryProcedure.ValidateAndTruncateTail(directory, NullLogger<RecoveryProcedure>.Instance));
    }
}
