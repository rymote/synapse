namespace Rymote.Synapse.Cluster.Internal;

internal sealed class ClusterManagerBundle(
    ClusterManager manager,
    SubscriptionPropagator subscriptionPropagator,
    PeerAtLeastOnceDispatcherFactory dispatcherFactory)
{
    public ClusterManager Manager { get; } = manager ?? throw new ArgumentNullException(nameof(manager));
    public SubscriptionPropagator SubscriptionPropagator { get; } = subscriptionPropagator ?? throw new ArgumentNullException(nameof(subscriptionPropagator));
    public PeerAtLeastOnceDispatcherFactory DispatcherFactory { get; } = dispatcherFactory ?? throw new ArgumentNullException(nameof(dispatcherFactory));
}
