using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Gossip.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster.Gossip;

public class GossipMembershipTableTests
{
    private static readonly DateTimeOffset Epoch = new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private static GossipMembershipTable CreateTable(
        DateTimeOffset currentTime,
        double suspectAfterSeconds = 5.0,
        double deadAfterSeconds = 15.0)
    {
        return new GossipMembershipTable(
            suspectAfterSeconds,
            deadAfterSeconds,
            () => currentTime);
    }

    private static IPEndPoint MakeEndPoint(int port = 7946) =>
        new(IPAddress.Loopback, port);

    [Fact]
    public void Update_AddsNewPeer_WithAliveHealth()
    {
        DateTimeOffset now = Epoch;
        GossipMembershipTable table = CreateTable(now);
        Guid peerIdentity = Guid.NewGuid();

        table.Update(peerIdentity, MakeEndPoint(), [], now);

        IReadOnlyList<GossipPeerState> snapshot = table.Snapshot();
        snapshot.Count.ShouldBe(1);
        snapshot[0].Identity.Value.ShouldBe(peerIdentity);
        snapshot[0].Health.ShouldBe(NodeHealth.Alive);
    }

    [Fact]
    public void Update_ExistingPeer_ResetsToAlive_WhenWasSuspect()
    {
        DateTimeOffset startTime = Epoch;
        GossipMembershipTable table = CreateTable(startTime);
        Guid peerIdentity = Guid.NewGuid();

        table.Update(peerIdentity, MakeEndPoint(), [], startTime);

        DateTimeOffset suspectTime = startTime.AddSeconds(6);
        IReadOnlyList<MembershipChange> changes = table.Tick(suspectTime);
        changes.ShouldContain(change =>
            change.Node.Identity.Value == peerIdentity && change.Kind == MembershipChangeKind.Updated);

        table.Snapshot()[0].Health.ShouldBe(NodeHealth.Suspect);

        table.Update(peerIdentity, MakeEndPoint(), [], suspectTime.AddSeconds(1));

        table.Snapshot()[0].Health.ShouldBe(NodeHealth.Alive);
    }

    [Fact]
    public void Tick_PeerBecomesAlive_NothingHappens_BeforeSuspectThreshold()
    {
        DateTimeOffset now = Epoch;
        GossipMembershipTable table = CreateTable(now);
        Guid peerIdentity = Guid.NewGuid();
        table.Update(peerIdentity, MakeEndPoint(), [], now);

        DateTimeOffset beforeSuspect = now.AddSeconds(4);
        IReadOnlyList<MembershipChange> changes = table.Tick(beforeSuspect);

        changes.ShouldBeEmpty();
        table.Snapshot()[0].Health.ShouldBe(NodeHealth.Alive);
    }

    [Fact]
    public void Tick_PeerBecomeSuspect_AfterSuspectThreshold()
    {
        DateTimeOffset now = Epoch;
        GossipMembershipTable table = CreateTable(now);
        Guid peerIdentity = Guid.NewGuid();
        table.Update(peerIdentity, MakeEndPoint(), [], now);

        DateTimeOffset afterSuspect = now.AddSeconds(6);
        IReadOnlyList<MembershipChange> changes = table.Tick(afterSuspect);

        changes.Count.ShouldBe(1);
        changes[0].Kind.ShouldBe(MembershipChangeKind.Updated);
        changes[0].Node.Identity.Value.ShouldBe(peerIdentity);
        changes[0].Node.Health.ShouldBe(NodeHealth.Suspect);
        table.Snapshot()[0].Health.ShouldBe(NodeHealth.Suspect);
    }

    [Fact]
    public void Tick_SuspectPeer_DoesNotFireAgain_OnSubsequentTick()
    {
        DateTimeOffset now = Epoch;
        GossipMembershipTable table = CreateTable(now);
        Guid peerIdentity = Guid.NewGuid();
        table.Update(peerIdentity, MakeEndPoint(), [], now);

        table.Tick(now.AddSeconds(6));

        IReadOnlyList<MembershipChange> secondChanges = table.Tick(now.AddSeconds(8));

        secondChanges.ShouldBeEmpty();
    }

    [Fact]
    public void Tick_PeerBecomesDead_AfterDeadThreshold_FiresLeftAndRemovesPeer()
    {
        DateTimeOffset now = Epoch;
        GossipMembershipTable table = CreateTable(now);
        Guid peerIdentity = Guid.NewGuid();
        table.Update(peerIdentity, MakeEndPoint(), [], now);

        DateTimeOffset afterDead = now.AddSeconds(16);
        IReadOnlyList<MembershipChange> changes = table.Tick(afterDead);

        changes.ShouldContain(change =>
            change.Node.Identity.Value == peerIdentity && change.Kind == MembershipChangeKind.Left);

        table.Snapshot().ShouldBeEmpty();
    }

    [Fact]
    public void Tick_AliveToSuspectToDead_FullTransitionPath()
    {
        DateTimeOffset now = Epoch;
        GossipMembershipTable table = CreateTable(now);
        Guid peerIdentity = Guid.NewGuid();
        table.Update(peerIdentity, MakeEndPoint(), [], now);

        IReadOnlyList<MembershipChange> suspectChanges = table.Tick(now.AddSeconds(6));
        suspectChanges.Count.ShouldBe(1);
        suspectChanges[0].Kind.ShouldBe(MembershipChangeKind.Updated);

        IReadOnlyList<MembershipChange> deadChanges = table.Tick(now.AddSeconds(16));
        deadChanges.Count.ShouldBe(1);
        deadChanges[0].Kind.ShouldBe(MembershipChangeKind.Left);

        table.Snapshot().ShouldBeEmpty();
    }

    [Fact]
    public void TryLearnPeer_NewPeer_ReturnsTrue()
    {
        DateTimeOffset now = Epoch;
        GossipMembershipTable table = CreateTable(now);
        Guid peerIdentity = Guid.NewGuid();

        bool learned = table.TryLearnPeer(peerIdentity, MakeEndPoint());

        learned.ShouldBeTrue();
        table.Snapshot().Count.ShouldBe(1);
    }

    [Fact]
    public void TryLearnPeer_ExistingPeer_ReturnsFalse()
    {
        DateTimeOffset now = Epoch;
        GossipMembershipTable table = CreateTable(now);
        Guid peerIdentity = Guid.NewGuid();
        table.Update(peerIdentity, MakeEndPoint(), [], now);

        bool learned = table.TryLearnPeer(peerIdentity, MakeEndPoint(7947));

        learned.ShouldBeFalse();
    }

    [Fact]
    public void Update_StoresSubscriptions()
    {
        DateTimeOffset now = Epoch;
        GossipMembershipTable table = CreateTable(now);
        Guid peerIdentity = Guid.NewGuid();

        table.Update(peerIdentity, MakeEndPoint(), ["EventA", "EventB"], now);

        IReadOnlyList<GossipPeerState> snapshot = table.Snapshot();
        snapshot[0].Subscriptions.ShouldContain("EventA");
        snapshot[0].Subscriptions.ShouldContain("EventB");
    }

    [Fact]
    public void MultiplePeers_TransitionIndependently()
    {
        DateTimeOffset now = Epoch;
        GossipMembershipTable table = CreateTable(now);

        Guid peerAlive = Guid.NewGuid();
        Guid peerStale = Guid.NewGuid();

        table.Update(peerAlive, MakeEndPoint(7946), [], now);
        table.Update(peerStale, MakeEndPoint(7947), [], now);

        table.Update(peerAlive, MakeEndPoint(7946), [], now.AddSeconds(5));

        IReadOnlyList<MembershipChange> changes = table.Tick(now.AddSeconds(6));

        changes.Count.ShouldBe(1);
        changes[0].Node.Identity.Value.ShouldBe(peerStale);
        changes[0].Kind.ShouldBe(MembershipChangeKind.Updated);
    }
}
