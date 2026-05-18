using System.Collections.Immutable;
using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Kubernetes.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster.Kubernetes;

public class EndpointSnapshotTests
{
    private static EndpointEntry MakeEntry(string ipAddress, int port = 8443)
    {
        NodeIdentity identity = new(PodIdentityResolver.ComputeVersion5Guid(
            PodIdentityResolver.KubernetesNamespaceGuid,
            ipAddress));
        return new EndpointEntry(identity, new IPEndPoint(IPAddress.Parse(ipAddress), port));
    }

    [Fact]
    public void Diff_EmptyToPreviousEmpty_ReturnsNoChanges()
    {
        EndpointSnapshot currentSnapshot = EndpointSnapshot.Empty;
        EndpointSnapshot previousSnapshot = EndpointSnapshot.Empty;

        IReadOnlyList<MembershipChange> changes = currentSnapshot.Diff(previousSnapshot);

        changes.ShouldBeEmpty();
    }

    [Fact]
    public void Diff_NewPeerAdded_ReturnsJoinedChange()
    {
        EndpointEntry newEntry = MakeEntry("10.0.0.1");
        EndpointSnapshot currentSnapshot = new(ImmutableList.Create(newEntry));
        EndpointSnapshot previousSnapshot = EndpointSnapshot.Empty;

        IReadOnlyList<MembershipChange> changes = currentSnapshot.Diff(previousSnapshot);

        changes.Count.ShouldBe(1);
        changes[0].Kind.ShouldBe(MembershipChangeKind.Joined);
        changes[0].Node.Identity.ShouldBe(newEntry.Identity);
    }

    [Fact]
    public void Diff_PeerRemoved_ReturnsLeftChange()
    {
        EndpointEntry removedEntry = MakeEntry("10.0.0.2");
        EndpointSnapshot currentSnapshot = EndpointSnapshot.Empty;
        EndpointSnapshot previousSnapshot = new(ImmutableList.Create(removedEntry));

        IReadOnlyList<MembershipChange> changes = currentSnapshot.Diff(previousSnapshot);

        changes.Count.ShouldBe(1);
        changes[0].Kind.ShouldBe(MembershipChangeKind.Left);
        changes[0].Node.Identity.ShouldBe(removedEntry.Identity);
    }

    [Fact]
    public void Diff_PeerPresentInBoth_ReturnsNoChanges()
    {
        EndpointEntry entry = MakeEntry("10.0.0.3");
        EndpointSnapshot currentSnapshot = new(ImmutableList.Create(entry));
        EndpointSnapshot previousSnapshot = new(ImmutableList.Create(entry));

        IReadOnlyList<MembershipChange> changes = currentSnapshot.Diff(previousSnapshot);

        changes.ShouldBeEmpty();
    }

    [Fact]
    public void Diff_OnePeerAddedOnePeerRemoved_ReturnsBothChanges()
    {
        EndpointEntry existingEntry = MakeEntry("10.0.0.4");
        EndpointEntry addedEntry = MakeEntry("10.0.0.5");
        EndpointEntry removedEntry = MakeEntry("10.0.0.6");

        EndpointSnapshot currentSnapshot = new(ImmutableList.Create(existingEntry, addedEntry));
        EndpointSnapshot previousSnapshot = new(ImmutableList.Create(existingEntry, removedEntry));

        IReadOnlyList<MembershipChange> changes = currentSnapshot.Diff(previousSnapshot);

        changes.Count.ShouldBe(2);
        changes.ShouldContain(change =>
            change.Kind == MembershipChangeKind.Joined &&
            change.Node.Identity == addedEntry.Identity);
        changes.ShouldContain(change =>
            change.Kind == MembershipChangeKind.Left &&
            change.Node.Identity == removedEntry.Identity);
    }

    [Fact]
    public void ToNodeDescriptors_ReturnsDescriptorPerEntry()
    {
        EndpointEntry entryOne = MakeEntry("10.0.1.1");
        EndpointEntry entryTwo = MakeEntry("10.0.1.2");
        EndpointSnapshot snapshot = new(ImmutableList.Create(entryOne, entryTwo));

        IReadOnlyList<INodeDescriptor> descriptors = snapshot.ToNodeDescriptors();

        descriptors.Count.ShouldBe(2);
        descriptors.ShouldContain(descriptor => descriptor.Identity == entryOne.Identity);
        descriptors.ShouldContain(descriptor => descriptor.Identity == entryTwo.Identity);
    }
}
