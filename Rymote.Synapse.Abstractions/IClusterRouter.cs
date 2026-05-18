namespace Rymote.Synapse;

public interface IClusterRouter
{
    Task RouteAsync<TPayload>(
        string typeName,
        Envelope<TPayload> envelope,
        IEventContext context,
        CancellationToken cancellationToken);
}
