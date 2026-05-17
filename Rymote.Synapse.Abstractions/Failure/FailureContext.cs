namespace Rymote.Synapse.Failure;

public sealed class FailureContext
{
    public required string TypeName { get; init; }
    public required Guid MessageId { get; init; }
    public required int Attempt { get; init; }
    public required Exception Exception { get; init; }
    public required IEventContext EventContext { get; init; }
}
