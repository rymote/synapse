namespace Rymote.Synapse.Tests.Serialization.MessagePack;

using System.Buffers;
using global::MessagePack;
using global::Rymote.Synapse.Serialization.MessagePack;
using Rymote.Synapse.Dispatch;
using Shouldly;
using Xunit;

public class EnvelopeCodecForwardCompatibilityTests
{
    [Fact]
    public void ReadEnvelope_IgnoresExtraTrailingOuterElements()
    {
        ArrayBufferWriter<byte> buffer = new();
        MessagePackWriter writer = new(buffer);

        writer.WriteArrayHeader(3);
        writer.WriteArrayHeader(10);
        writer.Write("Future/v1");
        writer.Write(Guid.CreateVersion7().ToByteArray());
        writer.Write(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        writer.WriteNil();
        writer.WriteNil();
        writer.WriteNil();
        writer.WriteNil();
        writer.WriteNil();
        writer.Write((byte)DispatchHint.Synchronous);
        writer.Write(0);
        writer.Write([0x10, 0x20]);
        writer.Write("vendor-future-field");
        writer.Flush();

        MessagePackEnvelopeCodec codec = new();

        var (header, payload) = codec.ReadEnvelope(new ReadOnlySequence<byte>(buffer.WrittenMemory));

        header.TypeName.ShouldBe("Future/v1");
        payload.ToArray().ShouldBe(new byte[] { 0x10, 0x20 });
    }
}
