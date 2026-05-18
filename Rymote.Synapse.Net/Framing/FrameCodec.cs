namespace Rymote.Synapse.Net.Framing;

using System.Buffers;
using System.Buffers.Binary;
using Rymote.Synapse.Networking;

public static class FrameCodec
{
    private const int HeaderSize = 9;
    private const int MinInnerLength = 5;

    public static void WriteFrame(IBufferWriter<byte> writer, Frame frame)
    {
        ArgumentNullException.ThrowIfNull(writer);

        int innerLength = MinInnerLength + frame.Payload.Length;
        Span<byte> header = writer.GetSpan(HeaderSize);

        BinaryPrimitives.WriteUInt32BigEndian(header, (uint)innerLength);
        header[4] = (byte)frame.Kind;
        BinaryPrimitives.WriteUInt32BigEndian(header.Slice(5, 4), frame.StreamId);
        writer.Advance(HeaderSize);

        if (frame.Payload.Length > 0)
        {
            writer.Write(frame.Payload.Span);
        }
    }

    public static bool TryReadFrame(
        ReadOnlySequence<byte> source,
        int maxFrameSize,
        out Frame frame,
        out SequencePosition consumed)
    {
        frame = default;
        consumed = source.Start;

        if (source.Length < 4)
        {
            return false;
        }

        Span<byte> lengthBytes = stackalloc byte[4];
        source.Slice(0, 4).CopyTo(lengthBytes);
        uint innerLength = BinaryPrimitives.ReadUInt32BigEndian(lengthBytes);

        if (innerLength < MinInnerLength)
        {
            throw new InvalidDataException(
                $"Frame inner-length {innerLength} is below minimum {MinInnerLength}.");
        }

        if (innerLength > (uint)maxFrameSize)
        {
            throw new InvalidDataException(
                $"Frame inner-length {innerLength} exceeds maximum {maxFrameSize}.");
        }

        long totalLength = 4L + innerLength;
        if (source.Length < totalLength)
        {
            return false;
        }

        ReadOnlySequence<byte> frameSequence = source.Slice(4, innerLength);
        Span<byte> small = stackalloc byte[MinInnerLength];
        frameSequence.Slice(0, MinInnerLength).CopyTo(small);

        FrameKind kind = (FrameKind)small[0];
        uint streamId = BinaryPrimitives.ReadUInt32BigEndian(small.Slice(1, 4));

        ReadOnlySequence<byte> payloadSequence = frameSequence.Slice(MinInnerLength);
        byte[] payload = payloadSequence.IsEmpty ? Array.Empty<byte>() : payloadSequence.ToArray();

        frame = new Frame(kind, streamId, payload);
        consumed = source.GetPosition(totalLength);
        return true;
    }
}
