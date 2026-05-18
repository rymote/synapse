using System.Text.Json.Serialization;

namespace Rymote.Synapse.AspNetCore.Internal;

internal sealed class SynapseHealthDocument
{
    [JsonPropertyName("self_identity")]
    public string? SelfIdentity { get; init; }

    [JsonPropertyName("peer_count")]
    public int PeerCount { get; init; }

    [JsonPropertyName("peers")]
    public required IReadOnlyList<SynapsePeerHealthEntry> Peers { get; init; }

    [JsonPropertyName("status")]
    public required string Status { get; init; }
}
