namespace Rymote.Synapse.Tests.Networking;

using global::MessagePack;
using global::Rymote.Synapse.Net.Configuration;
using global::Rymote.Synapse.Net.Handshake;
using global::Rymote.Synapse.Networking;
using Shouldly;
using Xunit;

public class HandshakeNegotiationTests
{
    [Fact]
    public async Task Negotiate_PeerVersionMismatch_Throws()
    {
        NetTransportOptionsStub options = new();
        NodeIdentity localIdentity = NodeIdentity.NewIdentity();

        HandshakeMessage peerMessage = new()
        {
            ProtocolVersion = 2,
            NodeIdentity = Guid.CreateVersion7().ToByteArray(),
            Capabilities = [],
            MaxFrameSize = 1024
        };
        byte[] peerBytes = MessagePackSerializer.Serialize(peerMessage, cancellationToken: TestContext.Current.CancellationToken);

        await Should.ThrowAsync<InvalidOperationException>(async () =>
        {
            await HandshakeNegotiator.NegotiateAsync(
                options,
                localIdentity,
                sendControlFrame: (_, _) => ValueTask.CompletedTask,
                receiveControlFrame: _ =>
                    new ValueTask<Frame>(new Frame(FrameKind.Control, 0u, peerBytes)),
                TestContext.Current.CancellationToken);
        });
    }

    [Fact]
    public async Task Negotiate_PeerNeverResponds_TimesOut()
    {
        NetTransportOptionsStub options = new() { HandshakeTimeout = TimeSpan.FromMilliseconds(100) };
        NodeIdentity localIdentity = NodeIdentity.NewIdentity();

        await Should.ThrowAsync<TimeoutException>(async () =>
        {
            await HandshakeNegotiator.NegotiateAsync(
                options,
                localIdentity,
                sendControlFrame: (_, _) => ValueTask.CompletedTask,
                receiveControlFrame: async ct =>
                {
                    await Task.Delay(TimeSpan.FromSeconds(10), ct);
                    return new Frame(FrameKind.Control, 0u, Array.Empty<byte>());
                },
                TestContext.Current.CancellationToken);
        });
    }

    [Fact]
    public async Task Negotiate_MaxFrameSize_NegotiatedToMin()
    {
        NetTransportOptionsStub options = new() { MaxFrameSize = 64 * 1024 * 1024 };
        NodeIdentity localIdentity = NodeIdentity.NewIdentity();
        Guid peerGuid = Guid.CreateVersion7();

        HandshakeMessage peerMessage = new()
        {
            ProtocolVersion = 1,
            NodeIdentity = peerGuid.ToByteArray(),
            Capabilities = [],
            MaxFrameSize = 16 * 1024 * 1024
        };
        byte[] peerBytes = MessagePackSerializer.Serialize(peerMessage, cancellationToken: TestContext.Current.CancellationToken);

        HandshakeNegotiator.Result result = await HandshakeNegotiator.NegotiateAsync(
            options,
            localIdentity,
            sendControlFrame: (_, _) => ValueTask.CompletedTask,
            receiveControlFrame: _ =>
                new ValueTask<Frame>(new Frame(FrameKind.Control, 0u, peerBytes)),
            TestContext.Current.CancellationToken);

        result.NegotiatedMaxFrameSize.ShouldBe(16 * 1024 * 1024);
        result.RemoteIdentity.Value.ShouldBe(peerGuid);
    }

    private sealed class NetTransportOptionsStub : NetTransportOptions { }
}
