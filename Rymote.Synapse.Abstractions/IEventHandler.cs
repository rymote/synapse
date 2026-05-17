namespace Rymote.Synapse;

public interface IEventHandler<TPayload>
{
    Task HandleAsync(
        Envelope<TPayload> envelope,
        IEventContext context,
        CancellationToken cancellationToken);
}
