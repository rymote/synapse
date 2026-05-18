using Rymote.Synapse.Serialization;
using Rymote.Synapse.Subscriptions;

namespace Rymote.Synapse.Cluster.Internal;

internal sealed class SubscriptionRegistryWatcher : ISubscriptionRegistryWatcher
{
    private readonly SubscriptionPropagator _propagator;
    private readonly ITypeRegistry _typeRegistry;

    public SubscriptionRegistryWatcher(
        SubscriptionRegistry subscriptionRegistry,
        SubscriptionPropagator propagator,
        ITypeRegistry typeRegistry)
    {
        ArgumentNullException.ThrowIfNull(subscriptionRegistry);
        _propagator = propagator ?? throw new ArgumentNullException(nameof(propagator));
        _typeRegistry = typeRegistry ?? throw new ArgumentNullException(nameof(typeRegistry));

        subscriptionRegistry.SubscriptionChanged += OnSubscriptionChanged;
    }

    private void OnSubscriptionChanged(object? sender, SubscriptionChangeEventArgs eventArgs)
    {
        string typeName = _typeRegistry.GetTypeName(eventArgs.PayloadType);
        if (eventArgs.Added)
        {
            _propagator.AddLocalSubscription(typeName);
        }
        else
        {
            _propagator.RemoveLocalSubscription(typeName);
        }
    }
}
