namespace Rymote.Synapse;

public sealed class DeadLetterEnvelope<TPayload>
{
    public required Envelope<TPayload> Original { get; init; }
    public required string DestinationName { get; init; }
    public required string LastExceptionType { get; init; }
    public required string LastExceptionMessage { get; init; }
    public required int Attempts { get; init; }
    public required DateTimeOffset DeadLetteredAt { get; init; }
}
