using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster.Redis;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster.Redis;

public class RedisMembershipOptionsTests
{
    [Fact]
    public void DefaultValues_AreCorrect()
    {
        NodeIdentity identity = NodeIdentity.NewIdentity();
        RedisMembershipOptions options = new()
        {
            ConfigurationString = "localhost:6379",
            ClusterName = "test",
            SelfIdentity = identity,
            SelfEndPoint = new IPEndPoint(IPAddress.Loopback, 8443)
        };

        options.HeartbeatIntervalSeconds.ShouldBe(5);
        options.HeartbeatTtlSeconds.ShouldBe(15);
        options.ClusterName.ShouldBe("test");
        options.ConfigurationString.ShouldBe("localhost:6379");
        options.SelfIdentity.ShouldBe(identity);
    }

    [Fact]
    public void HeartbeatValues_CanBeOverridden()
    {
        RedisMembershipOptions options = new()
        {
            ConfigurationString = "localhost:6379",
            ClusterName = "default",
            SelfIdentity = NodeIdentity.NewIdentity(),
            SelfEndPoint = new IPEndPoint(IPAddress.Loopback, 8443),
            HeartbeatIntervalSeconds = 10,
            HeartbeatTtlSeconds = 30
        };

        options.HeartbeatIntervalSeconds.ShouldBe(10);
        options.HeartbeatTtlSeconds.ShouldBe(30);
    }
}
