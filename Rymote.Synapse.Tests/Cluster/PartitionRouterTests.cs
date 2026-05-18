using System.Collections.Immutable;
using Rymote.Synapse.Cluster.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster;

public class PartitionRouterTests
{
    [Fact]
    public void PickOne_SameKeyAndCandidates_ReturnsSameWinner()
    {
        ImmutableHashSet<NodeIdentity> candidates = ImmutableHashSet.Create(
            NodeIdentity.NewIdentity(),
            NodeIdentity.NewIdentity(),
            NodeIdentity.NewIdentity());

        NodeIdentity firstPick = PartitionRouter.PickOne("order-42", candidates);
        NodeIdentity secondPick = PartitionRouter.PickOne("order-42", candidates);

        secondPick.ShouldBe(firstPick);
    }

    [Fact]
    public void PickOne_DifferentKeys_DistributeAcrossCandidates()
    {
        ImmutableHashSet<NodeIdentity> candidates = ImmutableHashSet.Create(
            NodeIdentity.NewIdentity(),
            NodeIdentity.NewIdentity(),
            NodeIdentity.NewIdentity());

        HashSet<NodeIdentity> seen = new();
        for (int index = 0; index < 1000; index++)
        {
            seen.Add(PartitionRouter.PickOne($"key-{index}", candidates));
        }

        seen.Count.ShouldBeGreaterThanOrEqualTo(2);
    }

    [Fact]
    public void PickOne_SingleCandidate_ReturnsThatCandidate()
    {
        NodeIdentity onlyCandidate = NodeIdentity.NewIdentity();
        ImmutableHashSet<NodeIdentity> candidates = ImmutableHashSet.Create(onlyCandidate);

        PartitionRouter.PickOne("any-key", candidates).ShouldBe(onlyCandidate);
    }

    [Fact]
    public void PickOne_EmptyCandidates_Throws()
    {
        Should.Throw<InvalidOperationException>(() =>
            PartitionRouter.PickOne("k", ImmutableHashSet<NodeIdentity>.Empty));
    }
}
