using System.Text.Json;
using Rymote.Synapse;
using Rymote.Synapse.Cluster.Redis.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Cluster.Redis;

public class MembershipChangeEnvelopeTests
{
    [Fact]
    public void JsonRoundTrip_JoinEnvelope_PreservesAllFields()
    {
        NodeIdentity identity = NodeIdentity.NewIdentity();

        MembershipChangeEnvelope original = new()
        {
            Kind = MembershipChangeKind.Join,
            NodeId = identity.Value.ToString("N"),
            Endpoint = "192.168.1.5:8443",
            Subscriptions = ["TypeA", "TypeB"]
        };

        string json = JsonSerializer.Serialize(original);
        MembershipChangeEnvelope? deserialized = JsonSerializer.Deserialize<MembershipChangeEnvelope>(json);

        deserialized.ShouldNotBeNull();
        deserialized.Kind.ShouldBe(MembershipChangeKind.Join);
        deserialized.NodeId.ShouldBe(original.NodeId);
        deserialized.Endpoint.ShouldBe("192.168.1.5:8443");
        deserialized.Subscriptions.ShouldBe(["TypeA", "TypeB"]);
    }

    [Fact]
    public void JsonRoundTrip_LeaveEnvelope_PreservesKind()
    {
        MembershipChangeEnvelope original = new()
        {
            Kind = MembershipChangeKind.Leave,
            NodeId = Guid.NewGuid().ToString("N"),
            Endpoint = "10.0.0.1:9000",
            Subscriptions = []
        };

        string json = JsonSerializer.Serialize(original);
        MembershipChangeEnvelope? deserialized = JsonSerializer.Deserialize<MembershipChangeEnvelope>(json);

        deserialized.ShouldNotBeNull();
        deserialized.Kind.ShouldBe(MembershipChangeKind.Leave);
        deserialized.Subscriptions.ShouldBeEmpty();
    }

    [Fact]
    public void JsonRoundTrip_SubscriptionEnvelope_PreservesSubscriptions()
    {
        MembershipChangeEnvelope original = new()
        {
            Kind = MembershipChangeKind.Subscription,
            NodeId = Guid.NewGuid().ToString("N"),
            Endpoint = "localhost:8080",
            Subscriptions = ["Rymote.Synapse.Tests.SomeEvent"]
        };

        string json = JsonSerializer.Serialize(original);
        MembershipChangeEnvelope? deserialized = JsonSerializer.Deserialize<MembershipChangeEnvelope>(json);

        deserialized.ShouldNotBeNull();
        deserialized.Kind.ShouldBe(MembershipChangeKind.Subscription);
        deserialized.Subscriptions.Count.ShouldBe(1);
        deserialized.Subscriptions[0].ShouldBe("Rymote.Synapse.Tests.SomeEvent");
    }

    [Fact]
    public void JsonPropertyNames_AreSnakeCase()
    {
        MembershipChangeEnvelope envelope = new()
        {
            Kind = MembershipChangeKind.Join,
            NodeId = "abc123",
            Endpoint = "1.2.3.4:8443",
            Subscriptions = []
        };

        string json = JsonSerializer.Serialize(envelope);

        json.ShouldContain("\"kind\"");
        json.ShouldContain("\"node_id\"");
        json.ShouldContain("\"endpoint\"");
        json.ShouldContain("\"subscriptions\"");
    }
}
