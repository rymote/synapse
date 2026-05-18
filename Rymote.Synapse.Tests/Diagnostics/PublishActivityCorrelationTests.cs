using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse;
using Rymote.Synapse.Diagnostics;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Diagnostics;

public class PublishActivityCorrelationTests
{
    private sealed record TestMessage(string Value);

    [Fact]
    public async Task PublishAsync_FiresPublishActivity_WhenListenerPresent()
    {
        List<Activity> capturedActivities = [];

        using ActivityListener listener = new()
        {
            ShouldListenTo = source => source.Name == SynapseInstrumentationConstants.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                lock (capturedActivities) capturedActivities.Add(activity);
            }
        };
        ActivitySource.AddActivityListener(listener);

        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton<Microsoft.Extensions.Logging.ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSynapse();

        await using ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();

        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        await bus.PublishAsync(new TestMessage("hello"), cancellationToken: TestContext.Current.CancellationToken);

        Activity? publishActivity = null;
        lock (capturedActivities)
        {
            publishActivity = capturedActivities.FirstOrDefault(
                activity => activity.OperationName == SynapseInstrumentationConstants.PublishActivityName);
        }

        publishActivity.ShouldNotBeNull("Expected a synapse.publish activity to be recorded.");
        publishActivity!.GetTagItem(SynapseInstrumentationConstants.TypeNameTag).ShouldNotBeNull();
    }

    [Fact]
    public async Task PublishAsync_ActivityTagsIncludeTypeName()
    {
        List<Activity> capturedActivities = [];

        using ActivityListener listener = new()
        {
            ShouldListenTo = source => source.Name == SynapseInstrumentationConstants.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                lock (capturedActivities) capturedActivities.Add(activity);
            }
        };
        ActivitySource.AddActivityListener(listener);

        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton<Microsoft.Extensions.Logging.ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSynapse();

        await using ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();

        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        await bus.PublishAsync(new TestMessage("correlation-test"), cancellationToken: TestContext.Current.CancellationToken);

        Activity? publishActivity = null;
        lock (capturedActivities)
        {
            publishActivity = capturedActivities.FirstOrDefault(
                activity => activity.OperationName == SynapseInstrumentationConstants.PublishActivityName);
        }

        publishActivity.ShouldNotBeNull();
        string? typeNameTag = publishActivity!.GetTagItem(SynapseInstrumentationConstants.TypeNameTag) as string;
        typeNameTag.ShouldNotBeNullOrEmpty();
    }
}
