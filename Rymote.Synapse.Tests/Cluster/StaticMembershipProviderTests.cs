using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster.Static;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster;

public class StaticMembershipProviderTests
{
    [Fact]
    public void Constructor_ReportsConfiguredMembersAndSelf()
    {
        NodeIdentity self = NodeIdentity.NewIdentity();
        NodeIdentity peer = NodeIdentity.NewIdentity();
        StaticMembershipOptions options = new()
        {
            SelfIdentity = self,
            SelfEndPoint = new IPEndPoint(IPAddress.Loopback, 8443),
            Peers = [new StaticPeerDescriptor(peer, new IPEndPoint(IPAddress.Loopback, 8444))]
        };

        StaticMembershipProvider provider = new(options);

        provider.Self.ShouldBe(self);
        provider.Members.Count.ShouldBe(1);
        provider.Members.Single().Identity.ShouldBe(peer);
    }

    [Fact]
    public void Constructor_SelfInPeerList_Throws()
    {
        NodeIdentity self = NodeIdentity.NewIdentity();
        StaticMembershipOptions options = new()
        {
            SelfIdentity = self,
            SelfEndPoint = new IPEndPoint(IPAddress.Loopback, 8443),
            Peers = [new StaticPeerDescriptor(self, new IPEndPoint(IPAddress.Loopback, 8443))]
        };

        Should.Throw<ArgumentException>(() => new StaticMembershipProvider(options));
    }
}
