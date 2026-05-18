using System.Collections.Immutable;
using System.Globalization;
using Rymote.Synapse.Persistence;

namespace Rymote.Synapse.Persistence.File.Internal;

internal sealed class SegmentDirectory
{
    private const string SegmentsSubdirectory = "segments";
    private const string SegmentFileExtension = ".seg";
    private const int SegmentFileNameDigits = 10;

    private readonly string _segmentsPath;
    private readonly object _mutationLock = new();
    private ImmutableSortedSet<uint> _segmentIds;

    public SegmentDirectory(string dataDirectory)
    {
        ArgumentException.ThrowIfNullOrEmpty(dataDirectory);
        _segmentsPath = Path.Combine(dataDirectory, SegmentsSubdirectory);
        Directory.CreateDirectory(_segmentsPath);
        _segmentIds = DiscoverSegmentIds(_segmentsPath);
    }

    public string SegmentsPath => _segmentsPath;

    public IReadOnlyList<uint> SegmentIds => _segmentIds.ToImmutableArray();

    public uint AllocateNextSegmentId()
    {
        lock (_mutationLock)
        {
            uint next = _segmentIds.Count == 0 ? 1u : _segmentIds.Max + 1u;
            _segmentIds = _segmentIds.Add(next);
            return next;
        }
    }

    public string PathForSegment(uint segmentId)
    {
        string fileName = segmentId.ToString("D" + SegmentFileNameDigits, CultureInfo.InvariantCulture)
            + SegmentFileExtension;
        return Path.Combine(_segmentsPath, fileName);
    }

    public void DeleteSealedAckedSegments(LogPosition minimumTrackedCursor, uint activeSegmentId)
    {
        (uint minSegmentId, _) = DecodeLogPosition(minimumTrackedCursor);

        lock (_mutationLock)
        {
            foreach (uint segmentId in _segmentIds)
            {
                if (segmentId == activeSegmentId) continue;
                if (segmentId >= minSegmentId) continue;

                SegmentFile.Delete(PathForSegment(segmentId));
                _segmentIds = _segmentIds.Remove(segmentId);
            }
        }
    }

    public static LogPosition EncodeLogPosition(uint segmentId, uint offsetInSegment)
    {
        ulong value = ((ulong)segmentId << 32) | offsetInSegment;
        return new LogPosition(value);
    }

    public static (uint SegmentId, uint OffsetInSegment) DecodeLogPosition(LogPosition position)
    {
        uint segmentId = (uint)(position.Value >> 32);
        uint offset = (uint)(position.Value & 0xFFFFFFFFu);
        return (segmentId, offset);
    }

    private static ImmutableSortedSet<uint> DiscoverSegmentIds(string segmentsPath)
    {
        if (!Directory.Exists(segmentsPath))
        {
            return ImmutableSortedSet<uint>.Empty;
        }

        ImmutableSortedSet<uint>.Builder builder = ImmutableSortedSet.CreateBuilder<uint>();
        foreach (string filePath in Directory.EnumerateFiles(segmentsPath, "*" + SegmentFileExtension))
        {
            string name = Path.GetFileNameWithoutExtension(filePath);
            if (uint.TryParse(name, NumberStyles.None, CultureInfo.InvariantCulture, out uint id))
            {
                builder.Add(id);
            }
        }
        return builder.ToImmutable();
    }
}
