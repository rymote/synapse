namespace Rymote.Synapse;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Serialization;
using Rymote.Synapse.Subscriptions;
using TypeRegistryImpl = Rymote.Synapse.TypeRegistry.TypeRegistry;

public static class SynapseServiceCollectionExtensions
{
    public static ISynapseBuilder AddSynapse(this IServiceCollection services) =>
        services.AddSynapse(_ => { });

    public static ISynapseBuilder AddSynapse(
        this IServiceCollection services,
        Action<SynapseBusOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        SynapseBusOptions options = ResolveExistingOrCreate(services);
        configure(options);

        services.TryAddSingleton(options);
        services.TryAddSingleton<ITypeRegistry, TypeRegistryImpl>();
        services.TryAddSingleton<SubscriptionRegistry>();
        services.TryAddSingleton<Internal.HandlerInvoker>();
        services.TryAddSingleton<DispatcherFactory>();
        services.TryAddSingleton<ISynapseBus, SynapseBus>();

        return new SynapseBuilder(services, options);
    }

    public static IServiceProvider ActivateSynapse(this IServiceProvider provider)
    {
        ArgumentNullException.ThrowIfNull(provider);
        IEnumerable<Subscription> subscriptions = provider.GetServices<Subscription>();
        foreach (Subscription subscription in subscriptions)
        {
            _ = subscription;
        }
        return provider;
    }

    private static SynapseBusOptions ResolveExistingOrCreate(IServiceCollection services)
    {
        ServiceDescriptor? descriptor = services
            .FirstOrDefault(s => s.ServiceType == typeof(SynapseBusOptions));

        if (descriptor?.ImplementationInstance is SynapseBusOptions existing)
        {
            return existing;
        }

        SynapseBusOptions options = new();
        services.AddSingleton(options);
        return options;
    }
}
