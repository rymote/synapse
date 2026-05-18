using System.Collections.Immutable;
using Rymote.Synapse.Cluster.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster;

public class InterestTableTests
{
    [Fact]
    public void OnPeerSnapshot_PopulatesInterest()
    {
        InterestTable table = new();
        NodeIdentity peer = NodeIdentity.NewIdentity();

        table.OnPeerSnapshot(peer, ["OrderPlaced/v1", "PaymentCaptured/v1"]);

        table.GetInterested("OrderPlaced/v1").ShouldContain(peer);
        table.GetInterested("PaymentCaptured/v1").ShouldContain(peer);
        table.GetInterested("Unknown/v1").ShouldBeEmpty();
    }

    [Fact]
    public void OnPeerUpdate_AddedTrue_AddsToInterest()
    {
        InterestTable table = new();
        NodeIdentity peer = NodeIdentity.NewIdentity();

        table.OnPeerUpdate(peer, "OrderPlaced/v1", added: true);

        table.GetInterested("OrderPlaced/v1").ShouldContain(peer);
    }

    [Fact]
    public void OnPeerUpdate_AddedFalse_RemovesFromInterest()
    {
        InterestTable table = new();
        NodeIdentity peer = NodeIdentity.NewIdentity();

        table.OnPeerUpdate(peer, "OrderPlaced/v1", added: true);
        table.OnPeerUpdate(peer, "OrderPlaced/v1", added: false);

        table.GetInterested("OrderPlaced/v1").ShouldNotContain(peer);
    }

    [Fact]
    public void OnPeerRemoved_DropsAllInterestForPeer()
    {
        InterestTable table = new();
        NodeIdentity peer = NodeIdentity.NewIdentity();
        NodeIdentity otherPeer = NodeIdentity.NewIdentity();
        table.OnPeerSnapshot(peer, ["A/v1", "B/v1"]);
        table.OnPeerSnapshot(otherPeer, ["B/v1"]);

        table.OnPeerRemoved(peer);

        table.GetInterested("A/v1").ShouldBeEmpty();
        table.GetInterested("B/v1").ShouldNotContain(peer);
        table.GetInterested("B/v1").ShouldContain(otherPeer);
    }
}
