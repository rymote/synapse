using MessagePack;
using MessagePack.Resolvers;
using Rymote.Synapse.Cluster.Gossip.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster.Gossip;

public class HeartbeatMessageCodecTests
{
    private static readonly MessagePackSerializerOptions SerializerOptions =
        MessagePackSerializerOptions.Standard
            .WithResolver(ContractlessStandardResolverAllowPrivate.Instance);

    [Fact]
    public void HeartbeatMessage_RoundTrips_AllFields()
    {
        Guid senderIdentity = Guid.NewGuid();
        HeartbeatMessage original = new()
        {
            SenderIdentity = senderIdentity,
            SenderEndPoint = "192.168.1.1:7946",
            KnownPeers =
            [
                new HeartbeatPeerInfo
                {
                    Identity = Guid.NewGuid(),
                    EndPoint = "192.168.1.2:7946"
                }
            ],
            SenderSubscriptions = ["MyEvent", "OtherEvent"],
            SentAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        byte[] bytes = MessagePackSerializer.Serialize(original, SerializerOptions,
            TestContext.Current.CancellationToken);
        HeartbeatMessage deserialized = MessagePackSerializer.Deserialize<HeartbeatMessage>(bytes, SerializerOptions,
            TestContext.Current.CancellationToken);

        deserialized.SenderIdentity.ShouldBe(original.SenderIdentity);
        deserialized.SenderEndPoint.ShouldBe(original.SenderEndPoint);
        deserialized.SentAtUnixMs.ShouldBe(original.SentAtUnixMs);
        deserialized.SenderSubscriptions.ShouldBe(original.SenderSubscriptions);
        deserialized.KnownPeers.Count.ShouldBe(1);
        deserialized.KnownPeers[0].Identity.ShouldBe(original.KnownPeers[0].Identity);
        deserialized.KnownPeers[0].EndPoint.ShouldBe(original.KnownPeers[0].EndPoint);
    }

    [Fact]
    public void HeartbeatMessage_EmptyKnownPeers_RoundTrips()
    {
        HeartbeatMessage original = new()
        {
            SenderIdentity = Guid.NewGuid(),
            SenderEndPoint = "10.0.0.1:7946",
            KnownPeers = [],
            SenderSubscriptions = [],
            SentAtUnixMs = 0
        };

        byte[] bytes = MessagePackSerializer.Serialize(original, SerializerOptions,
            TestContext.Current.CancellationToken);
        HeartbeatMessage deserialized = MessagePackSerializer.Deserialize<HeartbeatMessage>(bytes, SerializerOptions,
            TestContext.Current.CancellationToken);

        deserialized.KnownPeers.ShouldBeEmpty();
        deserialized.SenderSubscriptions.ShouldBeEmpty();
    }

    [Fact]
    public void HeartbeatPeerInfo_RoundTrips_AllFields()
    {
        Guid peerIdentity = Guid.NewGuid();
        HeartbeatPeerInfo original = new()
        {
            Identity = peerIdentity,
            EndPoint = "10.0.0.5:7946"
        };

        byte[] bytes = MessagePackSerializer.Serialize(original, SerializerOptions,
            TestContext.Current.CancellationToken);
        HeartbeatPeerInfo deserialized = MessagePackSerializer.Deserialize<HeartbeatPeerInfo>(bytes, SerializerOptions,
            TestContext.Current.CancellationToken);

        deserialized.Identity.ShouldBe(peerIdentity);
        deserialized.EndPoint.ShouldBe("10.0.0.5:7946");
    }
}
