using System.Text.Json;
using Rymote.Synapse.AspNetCore.Internal;
using Rymote.Synapse.Cluster.Peer;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.AspNetCore;

public class SynapseHealthStatusEvaluatorTests
{
    private static readonly NodeIdentity SelfIdentity = NodeIdentity.NewIdentity();

    [Fact]
    public void NoPeers_ReturnsHealthy()
    {
        SynapseHealthDocument document = SynapseHealthStatusEvaluator.Evaluate(SelfIdentity, []);

        document.Status.ShouldBe("healthy");
        document.PeerCount.ShouldBe(0);
        document.Peers.ShouldBeEmpty();
    }

    [Fact]
    public void AllPeersConnected_ReturnsHealthy()
    {
        NodeIdentity peerA = NodeIdentity.NewIdentity();
        NodeIdentity peerB = NodeIdentity.NewIdentity();

        SynapseHealthDocument document = SynapseHealthStatusEvaluator.Evaluate(SelfIdentity,
        [
            (peerA, ClusterPeerState.Connected),
            (peerB, ClusterPeerState.Connecting)
        ]);

        document.Status.ShouldBe("healthy");
        document.PeerCount.ShouldBe(2);
    }

    [Fact]
    public void AnyPeerReconnecting_ReturnsDegraded()
    {
        NodeIdentity peerA = NodeIdentity.NewIdentity();
        NodeIdentity peerB = NodeIdentity.NewIdentity();

        SynapseHealthDocument document = SynapseHealthStatusEvaluator.Evaluate(SelfIdentity,
        [
            (peerA, ClusterPeerState.Connected),
            (peerB, ClusterPeerState.Reconnecting)
        ]);

        document.Status.ShouldBe("degraded");
    }

    [Fact]
    public void AnyPeerDisconnected_ReturnsDegraded()
    {
        NodeIdentity peerA = NodeIdentity.NewIdentity();

        SynapseHealthDocument document = SynapseHealthStatusEvaluator.Evaluate(SelfIdentity,
        [
            (peerA, ClusterPeerState.Disconnected)
        ]);

        document.Status.ShouldBe("degraded");
    }

    [Fact]
    public void AnyPeerDead_ReturnsUnhealthy()
    {
        NodeIdentity peerA = NodeIdentity.NewIdentity();
        NodeIdentity peerB = NodeIdentity.NewIdentity();

        SynapseHealthDocument document = SynapseHealthStatusEvaluator.Evaluate(SelfIdentity,
        [
            (peerA, ClusterPeerState.Connected),
            (peerB, ClusterPeerState.Dead)
        ]);

        document.Status.ShouldBe("unhealthy");
    }

    [Fact]
    public void DeadBeatsReconnecting_ReturnsUnhealthy()
    {
        NodeIdentity peerA = NodeIdentity.NewIdentity();
        NodeIdentity peerB = NodeIdentity.NewIdentity();

        SynapseHealthDocument document = SynapseHealthStatusEvaluator.Evaluate(SelfIdentity,
        [
            (peerA, ClusterPeerState.Reconnecting),
            (peerB, ClusterPeerState.Dead)
        ]);

        document.Status.ShouldBe("unhealthy");
    }

    [Fact]
    public void NullManager_ReturnsHealthyWithEmptyPeers()
    {
        SynapseHealthDocument document = SynapseHealthStatusEvaluator.Evaluate(manager: null);

        document.Status.ShouldBe("healthy");
        document.PeerCount.ShouldBe(0);
        document.Peers.ShouldBeEmpty();
        document.SelfIdentity.ShouldBeNull();
    }

    [Fact]
    public void PeerEntries_HaveCorrectIdentityAndStateStrings()
    {
        NodeIdentity peerA = NodeIdentity.NewIdentity();

        SynapseHealthDocument document = SynapseHealthStatusEvaluator.Evaluate(SelfIdentity,
        [
            (peerA, ClusterPeerState.Connected)
        ]);

        document.Peers.Count.ShouldBe(1);
        document.Peers[0].Identity.ShouldBe(peerA.Value.ToString("N"));
        document.Peers[0].State.ShouldBe("connected");
    }

    [Fact]
    public void SelfIdentity_IsIncludedInDocument()
    {
        SynapseHealthDocument document = SynapseHealthStatusEvaluator.Evaluate(SelfIdentity, []);

        document.SelfIdentity.ShouldBe(SelfIdentity.Value.ToString("N"));
    }

    [Fact]
    public void Document_SerializesAndDeserializesRoundTrip()
    {
        NodeIdentity peerA = NodeIdentity.NewIdentity();

        SynapseHealthDocument original = SynapseHealthStatusEvaluator.Evaluate(SelfIdentity,
        [
            (peerA, ClusterPeerState.Connected)
        ]);

        string json = JsonSerializer.Serialize(original);
        SynapseHealthDocument? deserialized = JsonSerializer.Deserialize<SynapseHealthDocument>(json);

        deserialized.ShouldNotBeNull();
        deserialized.Status.ShouldBe(original.Status);
        deserialized.PeerCount.ShouldBe(original.PeerCount);
        deserialized.SelfIdentity.ShouldBe(original.SelfIdentity);
        deserialized.Peers.Count.ShouldBe(original.Peers.Count);
        deserialized.Peers[0].Identity.ShouldBe(original.Peers[0].Identity);
        deserialized.Peers[0].State.ShouldBe(original.Peers[0].State);
    }

    [Fact]
    public void Document_JsonPropertyNames_AreSnakeCase()
    {
        SynapseHealthDocument document = SynapseHealthStatusEvaluator.Evaluate(SelfIdentity, []);

        string json = JsonSerializer.Serialize(document);

        json.ShouldContain("\"self_identity\"");
        json.ShouldContain("\"peer_count\"");
        json.ShouldContain("\"peers\"");
        json.ShouldContain("\"status\"");
    }
}
