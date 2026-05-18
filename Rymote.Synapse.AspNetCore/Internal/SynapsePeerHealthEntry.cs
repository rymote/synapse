using System.Text.Json.Serialization;

namespace Rymote.Synapse.AspNetCore.Internal;

internal sealed class SynapsePeerHealthEntry
{
    [JsonPropertyName("identity")]
    public required string Identity { get; init; }

    [JsonPropertyName("state")]
    public required string State { get; init; }
}
