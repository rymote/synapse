namespace Rymote.Synapse;

public interface ISynapseBus
{
    Task PublishAsync<TPayload>(
        TPayload payload,
        PublishOptions? options = null,
        CancellationToken cancellationToken = default);

    Subscription Subscribe<TPayload>(
        Func<Envelope<TPayload>, IEventContext, CancellationToken, Task> handler);
}
