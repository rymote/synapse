namespace Rymote.Synapse.Dispatch;

public abstract record DeadLetterDestination
{
    public sealed record Channel(string Name) : DeadLetterDestination;

    public sealed record Custom(
        Func<Envelope<object>, IEventContext, CancellationToken, Task> Handler) : DeadLetterDestination;
}
