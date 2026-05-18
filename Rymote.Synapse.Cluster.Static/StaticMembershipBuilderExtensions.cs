using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Static;

public static class StaticMembershipBuilderExtensions
{
    public static ISynapseBuilder UseStaticMembership(
        this ISynapseBuilder builder,
        Action<StaticMembershipOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        StaticMembershipOptions options =
            (StaticMembershipOptions)System.Runtime.CompilerServices.RuntimeHelpers
                .GetUninitializedObject(typeof(StaticMembershipOptions));
        configure(options);

        builder.Services.AddSingleton(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<IMembershipProvider>(
            _ => new StaticMembershipProvider(options)));
        builder.Services.AddSingleton(serviceProvider =>
            (StaticMembershipProvider)serviceProvider.GetRequiredService<IMembershipProvider>());

        return builder;
    }
}
