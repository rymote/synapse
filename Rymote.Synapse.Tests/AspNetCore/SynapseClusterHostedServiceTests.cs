using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse.AspNetCore;
using Rymote.Synapse.AspNetCore.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.AspNetCore;

public class SynapseClusterHostedServiceTests
{
    [Fact]
    public async Task StartAsync_WithNoClusterManager_CompletesWithoutThrowing()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton<Microsoft.Extensions.Logging.ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSynapseHosted();
        await using ServiceProvider provider = services.BuildServiceProvider();

        SynapseClusterHostedService service = new(
            provider,
            NullLogger<SynapseClusterHostedService>.Instance);

        await Should.NotThrowAsync(
            () => service.StartAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task StopAsync_WithNoClusterManager_CompletesWithoutThrowing()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton<Microsoft.Extensions.Logging.ILoggerFactory>(NullLoggerFactory.Instance);
        await using ServiceProvider provider = services.BuildServiceProvider();

        SynapseClusterHostedService service = new(
            provider,
            NullLogger<SynapseClusterHostedService>.Instance);

        await Should.NotThrowAsync(
            () => service.StopAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public void AddSynapseHosted_RegistersHostedService()
    {
        ServiceCollection services = new();
        services.AddSynapseHosted();

        ServiceDescriptor? descriptor = services.FirstOrDefault(
            descriptor => descriptor.ImplementationType == typeof(SynapseClusterHostedService));

        descriptor.ShouldNotBeNull();
    }
}
