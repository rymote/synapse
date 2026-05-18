namespace Rymote.Synapse.Tests.Networking;

using global::MessagePack;
using global::Rymote.Synapse.Net.Handshake;
using Shouldly;
using Xunit;

public class HandshakeMessageTests
{
    [Fact]
    public void RoundTrip_PreservesAllFields()
    {
        HandshakeMessage original = new()
        {
            ProtocolVersion = 1,
            NodeIdentity = Guid.CreateVersion7().ToByteArray(),
            Capabilities = ["a", "b"],
            MaxFrameSize = 16 * 1024 * 1024
        };

        byte[] bytes = MessagePackSerializer.Serialize(original, cancellationToken: TestContext.Current.CancellationToken);
        HandshakeMessage decoded = MessagePackSerializer.Deserialize<HandshakeMessage>(bytes, cancellationToken: TestContext.Current.CancellationToken);

        decoded.ProtocolVersion.ShouldBe(original.ProtocolVersion);
        decoded.NodeIdentity.ShouldBe(original.NodeIdentity);
        decoded.Capabilities.ShouldBe(original.Capabilities);
        decoded.MaxFrameSize.ShouldBe(original.MaxFrameSize);
    }

    [Fact]
    public void RoundTrip_DefaultValues_ProducesValidMessage()
    {
        HandshakeMessage original = new();
        byte[] bytes = MessagePackSerializer.Serialize(original, cancellationToken: TestContext.Current.CancellationToken);
        HandshakeMessage decoded = MessagePackSerializer.Deserialize<HandshakeMessage>(bytes, cancellationToken: TestContext.Current.CancellationToken);

        decoded.ProtocolVersion.ShouldBe(0);
        decoded.NodeIdentity.ShouldBeEmpty();
        decoded.Capabilities.ShouldBeEmpty();
        decoded.MaxFrameSize.ShouldBe(0);
    }
}
