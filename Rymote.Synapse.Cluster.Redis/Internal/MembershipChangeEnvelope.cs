using System.Text.Json.Serialization;

namespace Rymote.Synapse.Cluster.Redis.Internal;

internal sealed class MembershipChangeEnvelope
{
    [JsonPropertyName("kind")]
    public MembershipChangeKind Kind { get; set; }

    [JsonPropertyName("node_id")]
    public string NodeId { get; set; } = string.Empty;

    [JsonPropertyName("endpoint")]
    public string Endpoint { get; set; } = string.Empty;

    [JsonPropertyName("subscriptions")]
    public List<string> Subscriptions { get; set; } = [];
}
