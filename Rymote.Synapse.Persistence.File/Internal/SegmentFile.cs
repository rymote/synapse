namespace Rymote.Synapse.Persistence.File.Internal;

internal sealed class SegmentFile : IDisposable
{
    private readonly FileStream _stream;
    private readonly bool _writable;
    private int _disposed;

    public uint SegmentId { get; }
    public string Path { get; }
    public long CurrentOffset => _stream.Length;

    private SegmentFile(uint segmentId, string path, FileStream stream, bool writable)
    {
        SegmentId = segmentId;
        Path = path;
        _stream = stream;
        _writable = writable;
    }

    public static SegmentFile Create(uint segmentId, string path)
    {
        FileStream stream = new(
            path,
            FileMode.CreateNew,
            FileAccess.ReadWrite,
            FileShare.Read);
        return new SegmentFile(segmentId, path, stream, writable: true);
    }

    public static SegmentFile OpenForAppend(uint segmentId, string path)
    {
        FileStream stream = new(
            path,
            FileMode.Open,
            FileAccess.ReadWrite,
            FileShare.Read);
        stream.Seek(0, SeekOrigin.End);
        return new SegmentFile(segmentId, path, stream, writable: true);
    }

    public static SegmentFile OpenForRead(uint segmentId, string path)
    {
        FileStream stream = new(
            path,
            FileMode.Open,
            FileAccess.Read,
            FileShare.ReadWrite);
        return new SegmentFile(segmentId, path, stream, writable: false);
    }

    public static void Delete(string path)
    {
        if (System.IO.File.Exists(path))
        {
            System.IO.File.Delete(path);
        }
    }

    public void Append(ReadOnlySpan<byte> bytes)
    {
        if (!_writable) throw new InvalidOperationException("Segment is opened read-only.");
        _stream.Write(bytes);
    }

    public void Flush()
    {
        if (!_writable) return;
        _stream.Flush(flushToDisk: true);
    }

    public void TruncateTo(long offset)
    {
        if (!_writable) throw new InvalidOperationException("Segment is opened read-only.");
        _stream.SetLength(offset);
        _stream.Flush(flushToDisk: true);
    }

    public IEnumerable<LoggedEnvelopeRecord> ReadFrom(long startOffset)
    {
        foreach ((LoggedEnvelopeRecord record, long _, int _) in ReadFromWithOffsets(startOffset))
        {
            yield return record;
        }
    }

    public IEnumerable<(LoggedEnvelopeRecord Record, long Offset, int Size)> ReadFromWithOffsets(long startOffset)
    {
        if (startOffset >= _stream.Length) yield break;

        _stream.Seek(startOffset, SeekOrigin.Begin);
        long remaining = _stream.Length - startOffset;
        byte[] buffer = new byte[remaining];
        int total = 0;
        while (total < remaining)
        {
            int read = _stream.Read(buffer, total, (int)remaining - total);
            if (read == 0) break;
            total += read;
        }

        long offsetInSegment = startOffset;
        ReadOnlyMemory<byte> memory = buffer.AsMemory(0, total);
        while (memory.Length > 0)
        {
            RecordReadResult result = RecordCodec.TryRead(memory, offsetInSegment);
            if (result is RecordReadOk ok)
            {
                yield return (ok.Record, offsetInSegment, ok.TotalBytesConsumed);
                memory = memory[ok.TotalBytesConsumed..];
                offsetInSegment += ok.TotalBytesConsumed;
            }
            else
            {
                yield break;
            }
        }
    }

    public RecordReadResult ProbeAt(long offset)
    {
        if (offset >= _stream.Length) return new RecordReadEndOfSegment();
        _stream.Seek(offset, SeekOrigin.Begin);
        long remaining = _stream.Length - offset;
        byte[] buffer = new byte[remaining];
        int total = 0;
        while (total < remaining)
        {
            int read = _stream.Read(buffer, total, (int)remaining - total);
            if (read == 0) break;
            total += read;
        }
        return RecordCodec.TryRead(buffer.AsMemory(0, total), offset);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
        _stream.Dispose();
    }
}
