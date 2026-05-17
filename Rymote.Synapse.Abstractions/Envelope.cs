namespace Rymote.Synapse;

using System.Collections.Immutable;

public sealed class Envelope<TPayload>
{
    public required TPayload Payload { get; init; }
    public required Guid MessageId { get; init; }
    public required DateTimeOffset Timestamp { get; init; }
    public Guid? CorrelationId { get; init; }
    public string? PartitionKey { get; init; }
    public IReadOnlyDictionary<string, string> Headers { get; init; } =
        ImmutableDictionary<string, string>.Empty;
    public string? TraceParent { get; init; }
    public string? TraceState { get; init; }
}
