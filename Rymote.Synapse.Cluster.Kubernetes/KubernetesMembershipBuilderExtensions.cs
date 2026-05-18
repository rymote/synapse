using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Kubernetes.Internal;

namespace Rymote.Synapse.Cluster.Kubernetes;

public static class KubernetesMembershipBuilderExtensions
{
    public static ISynapseBuilder UseKubernetesMembership(
        this ISynapseBuilder builder,
        Action<KubernetesMembershipOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        KubernetesMembershipOptions options = new()
        {
            ServiceName = string.Empty
        };
        configure(options);

        builder.Services.AddSingleton(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<IMembershipProvider>(serviceProvider =>
        {
            ILogger<KubernetesMembershipProvider> logger = serviceProvider
                .GetRequiredService<ILoggerFactory>()
                .CreateLogger<KubernetesMembershipProvider>();

            return new KubernetesMembershipProvider(options, logger);
        }));
        builder.Services.AddSingleton(serviceProvider =>
            (KubernetesMembershipProvider)serviceProvider.GetRequiredService<IMembershipProvider>());

        return builder;
    }
}
