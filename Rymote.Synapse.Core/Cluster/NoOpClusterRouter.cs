namespace Rymote.Synapse.Cluster;

internal sealed class NoOpClusterRouter : IClusterRouter
{
    public Task RouteAsync<TPayload>(
        string typeName,
        Envelope<TPayload> envelope,
        IEventContext context,
        CancellationToken cancellationToken) =>
        Task.CompletedTask;
}
