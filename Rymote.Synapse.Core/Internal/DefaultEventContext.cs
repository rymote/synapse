namespace Rymote.Synapse.Internal;

public sealed class DefaultEventContext : IEventContext
{
    public required string TypeName { get; init; }
    public required Guid MessageId { get; init; }
    public required int Attempt { get; init; }
    public required IReadOnlyDictionary<string, string> Headers { get; init; }
    public NodeIdentity? SourceNode { get; init; }
}
