using System.Net;
using Rymote.Synapse.Cluster.Gossip;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster.Gossip;

public class GossipMembershipOptionsTests
{
    [Fact]
    public void Defaults_HaveExpectedValues()
    {
        GossipMembershipOptions options = new()
        {
            SelfEndPoint = new IPEndPoint(IPAddress.Loopback, 7946)
        };

        options.SelfIdentity.ShouldBeNull();
        options.GossipPort.ShouldBe(7946);
        options.DataDirectory.ShouldBe("./gossip-state");
        options.Peers.ShouldBeEmpty();
        options.HeartbeatIntervalSeconds.ShouldBe(1.0);
        options.SuspectAfterSeconds.ShouldBe(5.0);
        options.DeadAfterSeconds.ShouldBe(15.0);
    }

    [Fact]
    public void Properties_CanBeOverridden()
    {
        GossipMembershipOptions options = new()
        {
            SelfEndPoint = new IPEndPoint(IPAddress.Loopback, 7946),
            GossipPort = 8000,
            DataDirectory = "/tmp/gossip",
            HeartbeatIntervalSeconds = 2.0,
            SuspectAfterSeconds = 10.0,
            DeadAfterSeconds = 30.0
        };

        options.GossipPort.ShouldBe(8000);
        options.DataDirectory.ShouldBe("/tmp/gossip");
        options.HeartbeatIntervalSeconds.ShouldBe(2.0);
        options.SuspectAfterSeconds.ShouldBe(10.0);
        options.DeadAfterSeconds.ShouldBe(30.0);
    }
}
