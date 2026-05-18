using Microsoft.Extensions.DependencyInjection;
using Rymote.Synapse.AspNetCore.Internal;

namespace Rymote.Synapse.AspNetCore;

public static class SynapseHostedServiceExtensions
{
    public static IServiceCollection AddSynapseHosted(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddHostedService<SynapseClusterHostedService>();
        return services;
    }
}
