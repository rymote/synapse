using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Cluster.Dispatch;
using Rymote.Synapse.Cluster.Internal;
using Rymote.Synapse.Internal;
using Rymote.Synapse.Networking;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Serialization;
using Rymote.Synapse.Subscriptions;

namespace Rymote.Synapse.Cluster;

public static class ClusterSynapseBuilderExtensions
{
    public static ISynapseBuilder UseCluster(
        this ISynapseBuilder builder,
        Action<ClusterOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);

        ClusterOptions options = new();
        configure?.Invoke(options);

        builder.Services.AddSingleton(options);

        builder.Services.AddSingleton<ClusterAckRegistry>();

        builder.Services.AddSingleton<PeerFireAndForgetDispatcher>(serviceProvider => new PeerFireAndForgetDispatcher(
            serviceProvider.GetRequiredService<IEnvelopeCodec>(),
            serviceProvider.GetRequiredService<ISerializer>(),
            serviceProvider.GetRequiredService<ITypeRegistry>(),
            serviceProvider.GetRequiredService<ILoggerFactory>().CreateLogger<PeerFireAndForgetDispatcher>()));

        builder.Services.AddSingleton<PeerSynchronousDispatcher>(serviceProvider => new PeerSynchronousDispatcher(
            serviceProvider.GetRequiredService<IEnvelopeCodec>(),
            serviceProvider.GetRequiredService<ISerializer>(),
            serviceProvider.GetRequiredService<ITypeRegistry>(),
            options.AtLeastOnceAckTimeout,
            serviceProvider.GetRequiredService<ILoggerFactory>().CreateLogger<PeerSynchronousDispatcher>()));

        builder.Services.AddSingleton<ClusterManagerBundle>(serviceProvider =>
        {
            ILoggerFactory loggerFactory = serviceProvider.GetRequiredService<ILoggerFactory>();

            Lazy<ISynapseBus> lazyBus = serviceProvider.GetRequiredService<Lazy<ISynapseBus>>();

            ClusterAckRegistry ackRegistry = serviceProvider.GetRequiredService<ClusterAckRegistry>();

            ClusterManager manager = new(
                options,
                serviceProvider.GetRequiredService<ITransport>(),
                serviceProvider.GetRequiredService<IMembershipProvider>(),
                lazyBus,
                serviceProvider.GetRequiredService<ITypeRegistry>(),
                serviceProvider.GetRequiredService<ISerializer>(),
                serviceProvider.GetRequiredService<IEnvelopeCodec>(),
                ackRegistry,
                loggerFactory);

            SubscriptionPropagator propagator = new(
                manager.Peers,
                loggerFactory.CreateLogger<SubscriptionPropagator>());

            manager.SetSubscriptionPropagator(propagator);

            IMessageLog? messageLog = serviceProvider.GetService<IMessageLog>();

            DeadPeerDrainer? deadPeerDrainer = null;
            if (messageLog is not null)
            {
                ISerializer? serializer = serviceProvider.GetService<ISerializer>();
                DeadLetterRouter deadLetterRouter = serviceProvider.GetRequiredService<DeadLetterRouter>();
                SynapseBusOptions busOptions = serviceProvider.GetRequiredService<SynapseBusOptions>();
                ITypeRegistry typeRegistry = serviceProvider.GetRequiredService<ITypeRegistry>();

                if (serializer is not null)
                {
                    deadPeerDrainer = new DeadPeerDrainer(
                        messageLog,
                        deadLetterRouter,
                        serializer,
                        busOptions,
                        typeRegistry,
                        loggerFactory.CreateLogger<DeadPeerDrainer>());
                }
            }

            PeerAtLeastOnceDispatcherFactory dispatcherFactory = new(
                serviceProvider.GetRequiredService<SynapseBusOptions>(),
                serviceProvider.GetRequiredService<ITypeRegistry>(),
                messageLog,
                serviceProvider.GetRequiredService<IEnvelopeCodec>(),
                options,
                loggerFactory,
                deadPeerDrainer);

            manager.SetDispatcherFactory(dispatcherFactory);

            return new ClusterManagerBundle(manager, propagator, dispatcherFactory);
        });

        builder.Services.AddSingleton<ClusterManager>(
            serviceProvider => serviceProvider.GetRequiredService<ClusterManagerBundle>().Manager);

        builder.Services.AddSingleton<PeerAtLeastOnceDispatcherFactory>(
            serviceProvider => serviceProvider.GetRequiredService<ClusterManagerBundle>().DispatcherFactory);

        builder.Services.Replace(ServiceDescriptor.Singleton<IClusterRouter>(serviceProvider =>
        {
            ClusterManagerBundle bundle = serviceProvider.GetRequiredService<ClusterManagerBundle>();
            SubscriptionRegistry subscriptionRegistry = serviceProvider.GetRequiredService<SubscriptionRegistry>();
            ITypeRegistry typeRegistry = serviceProvider.GetRequiredService<ITypeRegistry>();

            _ = new SubscriptionRegistryWatcher(subscriptionRegistry, bundle.SubscriptionPropagator, typeRegistry);

            return new ClusterRouter(
                bundle.Manager,
                serviceProvider.GetRequiredService<SynapseBusOptions>(),
                serviceProvider.GetRequiredService<PeerFireAndForgetDispatcher>(),
                serviceProvider.GetRequiredService<PeerSynchronousDispatcher>(),
                bundle.DispatcherFactory,
                serviceProvider.GetService<IMessageLog>(),
                serviceProvider.GetService<ISerializer>(),
                typeRegistry,
                serviceProvider.GetRequiredService<ILoggerFactory>().CreateLogger<ClusterRouter>());
        }));

        return builder;
    }
}
