namespace Rymote.Synapse.Tests.Networking;

using System.Buffers;
using global::Rymote.Synapse.Net.Framing;
using global::Rymote.Synapse.Networking;
using Shouldly;
using Xunit;

public class FrameSizeLimitTests
{
    [Fact]
    public void FrameCodec_OversizeFrame_ThrowsInvalidDataException()
    {
        ArrayBufferWriter<byte> writer = new();
        byte[] payload = new byte[1024];
        FrameCodec.WriteFrame(writer, new Frame(FrameKind.Data, 1u, payload));

        ReadOnlySequence<byte> bytes = new(writer.WrittenMemory);

        Should.Throw<System.IO.InvalidDataException>(() =>
            FrameCodec.TryReadFrame(bytes, maxFrameSize: 100, out _, out _));
    }
}
