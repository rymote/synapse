using System.Buffers;
using System.Buffers.Binary;
using System.IO.Hashing;
using MessagePack;
using MessagePack.Resolvers;

namespace Rymote.Synapse.Persistence.File.Internal;

internal static class RecordCodec
{
    public const int HeaderSize = 8;

    private static readonly MessagePackSerializerOptions BodyOptions =
        MessagePackSerializer.DefaultOptions.WithResolver(
            ContractlessStandardResolverAllowPrivate.Instance);

    public static void Encode(LoggedEnvelopeRecord record, IBufferWriter<byte> writer)
    {
        ArgumentNullException.ThrowIfNull(record);
        ArgumentNullException.ThrowIfNull(writer);

        byte[] body = MessagePackSerializer.Serialize(record, BodyOptions);
        if (body.Length == 0)
        {
            throw new InvalidOperationException("Encoded record body is empty.");
        }

        Span<byte> header = writer.GetSpan(HeaderSize)[..HeaderSize];
        BinaryPrimitives.WriteUInt32LittleEndian(header[..4], (uint)body.Length);
        uint crc = Crc32.HashToUInt32(body);
        BinaryPrimitives.WriteUInt32LittleEndian(header[4..8], crc);
        writer.Advance(HeaderSize);

        Span<byte> payloadSpan = writer.GetSpan(body.Length)[..body.Length];
        body.CopyTo(payloadSpan);
        writer.Advance(body.Length);
    }

    public static RecordReadResult TryRead(ReadOnlyMemory<byte> buffer, long offsetInSegment)
    {
        if (buffer.Length < HeaderSize)
        {
            return new RecordReadEndOfSegment();
        }

        ReadOnlySpan<byte> headerSpan = buffer.Span[..HeaderSize];
        uint payloadLength = BinaryPrimitives.ReadUInt32LittleEndian(headerSpan[..4]);
        uint declaredCrc = BinaryPrimitives.ReadUInt32LittleEndian(headerSpan[4..8]);

        if (payloadLength == 0)
        {
            return new RecordReadCorrupt("Declared payload length is zero.", offsetInSegment);
        }

        long total = HeaderSize + (long)payloadLength;
        if (buffer.Length < total)
        {
            return new RecordReadCorrupt("Declared payload length overruns buffer.", offsetInSegment);
        }

        ReadOnlyMemory<byte> payload = buffer.Slice(HeaderSize, (int)payloadLength);
        uint actualCrc = Crc32.HashToUInt32(payload.Span);
        if (actualCrc != declaredCrc)
        {
            return new RecordReadCorrupt(
                $"CRC32 mismatch: expected {declaredCrc:X8}, got {actualCrc:X8}.",
                offsetInSegment);
        }

        try
        {
            LoggedEnvelopeRecord record =
                MessagePackSerializer.Deserialize<LoggedEnvelopeRecord>(payload, BodyOptions);
            return new RecordReadOk(record, (int)total);
        }
        catch (MessagePackSerializationException deserializeException)
        {
            return new RecordReadCorrupt(
                $"MessagePack deserialization failed: {deserializeException.Message}",
                offsetInSegment);
        }
    }
}
