using System.Buffers;
using MessagePack;
using Rymote.Synapse;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Persistence.File.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Persistence.File;

public class RecordCodecTests
{
    private static LoggedEnvelopeRecord SampleRecord(string typeName = "Test/v1")
    {
        return new LoggedEnvelopeRecord
        {
            Header = new EnvelopeHeader
            {
                TypeName = typeName,
                MessageId = Guid.NewGuid(),
                Timestamp = DateTimeOffset.UtcNow,
                CorrelationId = null,
                PartitionKey = null,
                TraceParent = null,
                TraceState = null,
                Headers = new Dictionary<string, string>(),
                DispatchHint = DispatchHint.AtLeastOnce,
                Attempt = 0
            },
            PayloadBytes = [1, 2, 3, 4, 5],
            AppendedAtTicks = DateTimeOffset.UtcNow.UtcTicks
        };
    }

    [Fact]
    public void Encode_ThenDecode_RoundTrips()
    {
        LoggedEnvelopeRecord original = SampleRecord();
        ArrayBufferWriter<byte> writer = new();

        RecordCodec.Encode(original, writer);

        RecordReadResult result = RecordCodec.TryRead(writer.WrittenMemory, offsetInSegment: 0);

        result.ShouldBeOfType<RecordReadOk>();
        RecordReadOk ok = (RecordReadOk)result;
        ok.Record.Header.TypeName.ShouldBe(original.Header.TypeName);
        ok.Record.PayloadBytes.ShouldBe(original.PayloadBytes);
        ok.TotalBytesConsumed.ShouldBe(writer.WrittenCount);
    }

    [Fact]
    public void Decode_CrcMismatch_ReturnsCorrupt()
    {
        ArrayBufferWriter<byte> writer = new();
        RecordCodec.Encode(SampleRecord(), writer);
        byte[] bytes = writer.WrittenMemory.ToArray();
        bytes[bytes.Length - 1] ^= 0xFF;

        RecordReadResult result = RecordCodec.TryRead(bytes, offsetInSegment: 42);

        result.ShouldBeOfType<RecordReadCorrupt>();
        ((RecordReadCorrupt)result).Offset.ShouldBe(42L);
    }

    [Fact]
    public void Decode_ShortBuffer_ReturnsEndOfSegment()
    {
        ReadOnlyMemory<byte> bytes = new byte[3];

        RecordReadResult result = RecordCodec.TryRead(bytes, offsetInSegment: 0);

        result.ShouldBeOfType<RecordReadEndOfSegment>();
    }

    [Fact]
    public void Decode_DeclaredLengthOverrunsBuffer_ReturnsCorrupt()
    {
        byte[] bytes = new byte[16];
        System.Buffers.Binary.BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(0, 4), 999u);
        System.Buffers.Binary.BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(4, 4), 0u);

        RecordReadResult result = RecordCodec.TryRead(bytes, offsetInSegment: 0);

        result.ShouldBeOfType<RecordReadCorrupt>();
    }

    [Fact]
    public void Decode_DeclaredLengthZero_ReturnsCorrupt()
    {
        byte[] bytes = new byte[8];

        RecordReadResult result = RecordCodec.TryRead(bytes, offsetInSegment: 0);

        result.ShouldBeOfType<RecordReadCorrupt>();
    }
}
