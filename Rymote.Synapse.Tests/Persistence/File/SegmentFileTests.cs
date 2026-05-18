using System.Buffers;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Persistence.File.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Persistence.File;

public class SegmentFileTests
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
            PayloadBytes = [1, 2, 3, 4, 5],
            AppendedAtTicks = DateTimeOffset.UtcNow.UtcTicks
        };
        ArrayBufferWriter<byte> writer = new();
        RecordCodec.Encode(record, writer);
        return writer.WrittenMemory.ToArray();
    }

    [Fact]
    public void Create_AppendsAndReports_Position()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        string path = Path.Combine(tempDirectory.Path, "0000000001.seg");
        using SegmentFile segment = SegmentFile.Create(segmentId: 1, path);

        byte[] encoded = EncodeSampleRecord();
        long offsetBeforeAppend = segment.CurrentOffset;
        segment.Append(encoded);
        segment.Flush();

        segment.CurrentOffset.ShouldBe(offsetBeforeAppend + encoded.Length);
    }

    [Fact]
    public void OpenForRead_AfterAppend_YieldsTheRecord()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        string path = Path.Combine(tempDirectory.Path, "0000000001.seg");
        byte[] encoded = EncodeSampleRecord("HelloEvent/v1");

        using (SegmentFile segment = SegmentFile.Create(segmentId: 1, path))
        {
            segment.Append(encoded);
            segment.Flush();
        }

        using SegmentFile reader = SegmentFile.OpenForRead(segmentId: 1, path);
        List<LoggedEnvelopeRecord> records = reader.ReadFrom(startOffset: 0).ToList();

        records.Count.ShouldBe(1);
        records[0].Header.TypeName.ShouldBe("HelloEvent/v1");
    }

    [Fact]
    public void Delete_RemovesFile()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        string path = Path.Combine(tempDirectory.Path, "0000000001.seg");
        using (SegmentFile segment = SegmentFile.Create(segmentId: 1, path))
        {
            segment.Append(EncodeSampleRecord());
            segment.Flush();
        }

        SegmentFile.Delete(path);

        System.IO.File.Exists(path).ShouldBeFalse();
    }

    [Fact]
    public void ReadFrom_AtStartOffsetPastEnd_YieldsNothing()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        string path = Path.Combine(tempDirectory.Path, "0000000001.seg");
        byte[] encoded = EncodeSampleRecord();
        using (SegmentFile segment = SegmentFile.Create(segmentId: 1, path))
        {
            segment.Append(encoded);
            segment.Flush();
        }

        using SegmentFile reader = SegmentFile.OpenForRead(segmentId: 1, path);
        List<LoggedEnvelopeRecord> records = reader.ReadFrom(startOffset: encoded.Length).ToList();

        records.ShouldBeEmpty();
    }
}
