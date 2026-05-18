using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Redis.Internal;
using StackExchange.Redis;

namespace Rymote.Synapse.Cluster.Redis;

public static class RedisMembershipBuilderExtensions
{
    public static ISynapseBuilder UseRedisMembership(
        this ISynapseBuilder builder,
        Action<RedisMembershipOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        RedisMembershipOptions options =
            (RedisMembershipOptions)RuntimeHelpers.GetUninitializedObject(typeof(RedisMembershipOptions));
        configure(options);

        builder.Services.AddSingleton(options);
        builder.Services.Replace(ServiceDescriptor.Singleton<IMembershipProvider>(serviceProvider =>
        {
            ConfigurationOptions redisConfiguration = ConfigurationOptions.Parse(options.ConfigurationString);
            redisConfiguration.AbortOnConnectFail = false;

            IConnectionMultiplexer multiplexer = ConnectionMultiplexer.Connect(redisConfiguration);
            ILogger<RedisMembershipProvider> logger = serviceProvider
                .GetRequiredService<ILoggerFactory>()
                .CreateLogger<RedisMembershipProvider>();

            return new RedisMembershipProvider(options, multiplexer, logger);
        }));
        builder.Services.AddSingleton(serviceProvider =>
            (RedisMembershipProvider)serviceProvider.GetRequiredService<IMembershipProvider>());

        return builder;
    }
}
