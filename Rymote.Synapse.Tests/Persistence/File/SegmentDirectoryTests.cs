using Rymote.Synapse.Persistence;
using Rymote.Synapse.Persistence.File.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Persistence.File;

public class SegmentDirectoryTests
{
    [Fact]
    public void EncodeDecode_LogPosition_RoundTrips()
    {
        LogPosition position = SegmentDirectory.EncodeLogPosition(segmentId: 7, offsetInSegment: 12345);
        (uint segmentId, uint offset) = SegmentDirectory.DecodeLogPosition(position);
        segmentId.ShouldBe(7u);
        offset.ShouldBe(12345u);
    }

    [Fact]
    public void Discover_EmptyDirectory_NoSegments()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        SegmentDirectory directory = new(tempDirectory.Path);
        directory.SegmentIds.ShouldBeEmpty();
    }

    [Fact]
    public void AllocateNext_OnEmpty_StartsAtOne()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        SegmentDirectory directory = new(tempDirectory.Path);
        uint next = directory.AllocateNextSegmentId();
        next.ShouldBe(1u);
    }

    [Fact]
    public void AllocateNext_AfterExisting_IncrementsPastHighest()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        string segmentsDir = Path.Combine(tempDirectory.Path, "segments");
        Directory.CreateDirectory(segmentsDir);
        System.IO.File.WriteAllBytes(Path.Combine(segmentsDir, "0000000003.seg"), []);
        System.IO.File.WriteAllBytes(Path.Combine(segmentsDir, "0000000005.seg"), []);

        SegmentDirectory directory = new(tempDirectory.Path);
        directory.SegmentIds.ShouldBe([3u, 5u]);
        directory.AllocateNextSegmentId().ShouldBe(6u);
    }

    [Fact]
    public void DeleteSealedAcked_RemovesOnlyFullyAckedSealedSegments()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        string segmentsDir = Path.Combine(tempDirectory.Path, "segments");
        Directory.CreateDirectory(segmentsDir);
        string segment1 = Path.Combine(segmentsDir, "0000000001.seg");
        string segment2 = Path.Combine(segmentsDir, "0000000002.seg");
        System.IO.File.WriteAllBytes(segment1, new byte[100]);
        System.IO.File.WriteAllBytes(segment2, new byte[100]);

        SegmentDirectory directory = new(tempDirectory.Path);

        // Minimum cursor in segment 2 → segment 1 (id < 2) is sealed and fully past cursor → delete.
        LogPosition minimumCursor = SegmentDirectory.EncodeLogPosition(segmentId: 2, offsetInSegment: 0);
        directory.DeleteSealedAckedSegments(minimumCursor, activeSegmentId: 2);

        System.IO.File.Exists(segment1).ShouldBeFalse();
        System.IO.File.Exists(segment2).ShouldBeTrue();
    }
}
