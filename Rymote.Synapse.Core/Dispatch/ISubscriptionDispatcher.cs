namespace Rymote.Synapse.Dispatch;

public interface ISubscriptionDispatcher : IAsyncDisposable
{
    DispatchPolicy Policy { get; }

    Task DispatchAsync<TPayload>(
        Envelope<TPayload> envelope,
        IEventContext context,
        CancellationToken cancellationToken);
}
