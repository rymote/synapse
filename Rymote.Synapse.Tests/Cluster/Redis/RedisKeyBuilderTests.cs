using Rymote.Synapse;
using Rymote.Synapse.Cluster.Redis.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster.Redis;

public class RedisKeyBuilderTests
{
    [Fact]
    public void MemberKey_FormatsCorrectly()
    {
        NodeIdentity identity = new(Guid.Parse("12345678-1234-1234-1234-123456789abc"));
        string key = RedisKeyBuilder.MemberKey("production", identity);
        key.ShouldBe("synapse:production:members:123456781234123412341234567​89abc".Replace("​", ""));
    }

    [Fact]
    public void MemberKey_UsesNFormat_NoHyphens()
    {
        NodeIdentity identity = new(Guid.Parse("aaaabbbb-cccc-dddd-eeee-ffffffffffff"));
        string key = RedisKeyBuilder.MemberKey("default", identity);
        key.ShouldNotContain("-");
        key.ShouldStartWith("synapse:default:members:");
    }

    [Fact]
    public void MemberKeyPattern_FormatsCorrectly()
    {
        string pattern = RedisKeyBuilder.MemberKeyPattern("default");
        pattern.ShouldBe("synapse:default:members:*");
    }

    [Fact]
    public void MemberKeyPattern_UsesClusterName()
    {
        string pattern = RedisKeyBuilder.MemberKeyPattern("my-cluster");
        pattern.ShouldBe("synapse:my-cluster:members:*");
    }

    [Fact]
    public void MembershipEventsChannel_FormatsCorrectly()
    {
        string channel = RedisKeyBuilder.MembershipEventsChannel("staging");
        channel.ShouldBe("synapse:staging:membership-events");
    }

    [Fact]
    public void MemberKey_IsParsableBack_ToParts()
    {
        NodeIdentity identity = NodeIdentity.NewIdentity();
        string key = RedisKeyBuilder.MemberKey("test", identity);

        int lastColon = key.LastIndexOf(':');
        string guidPart = key[(lastColon + 1)..];

        Guid.TryParseExact(guidPart, "N", out Guid parsed).ShouldBeTrue();
        parsed.ShouldBe(identity.Value);
    }
}
