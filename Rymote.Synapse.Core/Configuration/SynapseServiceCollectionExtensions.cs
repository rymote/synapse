namespace Rymote.Synapse;

using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Internal;
using Rymote.Synapse.Persistence;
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
        services.TryAddSingleton<HandlerInvoker>();
        services.TryAddSingleton<DispatcherFactory>(serviceProvider => new DispatcherFactory(
            invoker: serviceProvider.GetRequiredService<HandlerInvoker>(),
            loggerFactory: serviceProvider.GetRequiredService<Microsoft.Extensions.Logging.ILoggerFactory>(),
            options: serviceProvider.GetRequiredService<SynapseBusOptions>(),
            typeRegistry: serviceProvider.GetRequiredService<ITypeRegistry>(),
            messageLog: serviceProvider.GetService<IMessageLog>(),
            serializer: serviceProvider.GetService<ISerializer>()));
        services.TryAddSingleton<Lazy<ISynapseBus>>(
            serviceProvider => new Lazy<ISynapseBus>(
                () => serviceProvider.GetRequiredService<ISynapseBus>()));
        services.TryAddSingleton<DeadLetterRouter>();
        services.TryAddSingleton<IClusterRouter, NoOpClusterRouter>();
        services.TryAddSingleton<ISynapseBus, SynapseBus>();

        options.RegisterOpenGenericDefault(typeof(DeadLetterEnvelope<>), () => new MessageTypeOptions
        {
            Dispatch = new DispatchPolicy.FireAndForget(
                Capacity: 1024,
                FullMode: BoundedChannelFullMode.DropOldest)
        });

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
