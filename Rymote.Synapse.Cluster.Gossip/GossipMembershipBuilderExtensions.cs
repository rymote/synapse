using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Gossip.Internal;

namespace Rymote.Synapse.Cluster.Gossip;

public static class GossipMembershipBuilderExtensions
{
    public static ISynapseBuilder UseGossipMembership(
        this ISynapseBuilder builder,
        Action<GossipMembershipOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        GossipMembershipOptions options =
            (GossipMembershipOptions)RuntimeHelpers.GetUninitializedObject(typeof(GossipMembershipOptions));
        configure(options);

        builder.Services.AddSingleton(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<IMembershipProvider>(serviceProvider =>
        {
            ILogger<GossipMembershipProvider> logger = serviceProvider
                .GetRequiredService<ILoggerFactory>()
                .CreateLogger<GossipMembershipProvider>();

            return new GossipMembershipProvider(options, logger);
        }));
        builder.Services.AddSingleton(serviceProvider =>
            (GossipMembershipProvider)serviceProvider.GetRequiredService<IMembershipProvider>());

        return builder;
    }
}
