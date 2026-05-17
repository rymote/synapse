namespace Rymote.Synapse;

using System.Collections.Immutable;
using Rymote.Synapse.Dispatch;

public sealed class EnvelopeHeader
{
    public required string TypeName { get; init; }
    public required Guid MessageId { get; init; }
    public required DateTimeOffset Timestamp { get; init; }
    public Guid? CorrelationId { get; init; }
    public string? PartitionKey { get; init; }
    public string? TraceParent { get; init; }
    public string? TraceState { get; init; }
    public IReadOnlyDictionary<string, string> Headers { get; init; } =
        ImmutableDictionary<string, string>.Empty;
    public DispatchHint DispatchHint { get; init; }
    public int Attempt { get; init; }
}
