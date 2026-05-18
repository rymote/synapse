namespace Rymote.Synapse.Tests.Networking;

using System.Buffers;
using global::Rymote.Synapse.Net.Framing;
using global::Rymote.Synapse.Networking;
using Shouldly;
using Xunit;

public class FrameCodecTests
{
    [Fact]
    public void WriteThenRead_RoundTrips()
    {
        Frame original = new(FrameKind.Data, 42u, new byte[] { 1, 2, 3, 4, 5 });

        ArrayBufferWriter<byte> writer = new();
        FrameCodec.WriteFrame(writer, original);

        ReadOnlySequence<byte> bytes = new(writer.WrittenMemory);
        SequencePosition consumed = bytes.Start;
        bool parsed = FrameCodec.TryReadFrame(bytes, maxFrameSize: 1024, out Frame decoded, out consumed);

        parsed.ShouldBeTrue();
        decoded.Kind.ShouldBe(FrameKind.Data);
        decoded.StreamId.ShouldBe(42u);
        decoded.Payload.ToArray().ShouldBe(new byte[] { 1, 2, 3, 4, 5 });
    }

    [Fact]
    public void WriteThenRead_EmptyPayload_RoundTrips()
    {
        Frame original = new(FrameKind.Ping, 0u, ReadOnlyMemory<byte>.Empty);

        ArrayBufferWriter<byte> writer = new();
        FrameCodec.WriteFrame(writer, original);

        ReadOnlySequence<byte> bytes = new(writer.WrittenMemory);
        bool parsed = FrameCodec.TryReadFrame(bytes, maxFrameSize: 1024, out Frame decoded, out _);

        parsed.ShouldBeTrue();
        decoded.Kind.ShouldBe(FrameKind.Ping);
        decoded.StreamId.ShouldBe(0u);
        decoded.Payload.Length.ShouldBe(0);
    }

    [Fact]
    public void TryReadFrame_TruncatedInput_ReturnsFalse()
    {
        // length prefix says 100 bytes, but only 2 bytes follow
        byte[] truncated = [0x00, 0x00, 0x00, 0x64, 0x01, 0x02];

        ReadOnlySequence<byte> bytes = new(truncated);
        bool parsed = FrameCodec.TryReadFrame(bytes, maxFrameSize: 1024, out _, out _);

        parsed.ShouldBeFalse();
    }

    [Fact]
    public void TryReadFrame_OversizeFrame_Throws()
    {
        // length prefix = 2048 (oversize for cap of 1024)
        byte[] oversize = [0x00, 0x00, 0x08, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00];

        ReadOnlySequence<byte> bytes = new(oversize);

        Should.Throw<InvalidDataException>(() =>
            FrameCodec.TryReadFrame(bytes, maxFrameSize: 1024, out _, out _));
    }

    [Fact]
    public void TryReadFrame_TooShortInner_Throws()
    {
        // length = 4 (< 5 minimum: kind + streamId)
        byte[] tooShort = [0x00, 0x00, 0x00, 0x04, 0x01, 0x00, 0x00, 0x00];

        ReadOnlySequence<byte> bytes = new(tooShort);

        Should.Throw<InvalidDataException>(() =>
            FrameCodec.TryReadFrame(bytes, maxFrameSize: 1024, out _, out _));
    }

    [Fact]
    public void TryReadFrame_LargePayload_RoundTrips()
    {
        byte[] payload = new byte[16 * 1024];
        Random.Shared.NextBytes(payload);
        Frame original = new(FrameKind.Data, 7u, payload);

        ArrayBufferWriter<byte> writer = new();
        FrameCodec.WriteFrame(writer, original);

        ReadOnlySequence<byte> bytes = new(writer.WrittenMemory);
        bool parsed = FrameCodec.TryReadFrame(bytes, maxFrameSize: 32 * 1024, out Frame decoded, out _);

        parsed.ShouldBeTrue();
        decoded.Payload.ToArray().ShouldBe(payload);
    }
}
