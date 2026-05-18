using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.AspNetCore.Internal;

internal sealed partial class SynapseClusterHostedService : IHostedService
{
    private readonly IServiceProvider _serviceProvider;
    private readonly ILogger<SynapseClusterHostedService> _logger;

    public SynapseClusterHostedService(
        IServiceProvider serviceProvider,
        ILogger<SynapseClusterHostedService> logger)
    {
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        ClusterManager? manager = _serviceProvider.GetService<ClusterManager>();
        if (manager is null)
        {
            LogNoClusterManagerRegistered(_logger);
            return;
        }

        await manager.StartAsync(cancellationToken);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        ClusterManager? manager = _serviceProvider.GetService<ClusterManager>();
        if (manager is null) return;

        await manager.DisposeAsync();
    }

    [LoggerMessage(EventId = 9001, Level = LogLevel.Debug,
        Message = "No ClusterManager registered; skipping cluster start. Call UseCluster() to enable clustering.")]
    private static partial void LogNoClusterManagerRegistered(ILogger logger);
}
