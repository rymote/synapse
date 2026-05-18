using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse;
using Rymote.Synapse.Diagnostics;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Diagnostics;

public class HandlerActivityCorrelationTests
{
    private sealed record TraceableMessage(string Value);

    [Fact]
    public async Task PublishAsync_FiresPublishSpan_MatchingSourceName()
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

        TaskCompletionSource handlerCompletionSource = new(TaskCreationOptions.RunContinuationsAsynchronously);

        Subscription subscription = bus.Subscribe<TraceableMessage>((envelope, context, cancellationToken) =>
        {
            handlerCompletionSource.TrySetResult();
            return Task.CompletedTask;
        });

        await bus.PublishAsync(new TraceableMessage("handler-trace"), cancellationToken: TestContext.Current.CancellationToken);
        await handlerCompletionSource.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Activity? publishActivity = null;
        lock (capturedActivities)
        {
            publishActivity = capturedActivities.FirstOrDefault(
                activity => activity.OperationName == SynapseInstrumentationConstants.PublishActivityName);
        }

        publishActivity.ShouldNotBeNull("A synapse.publish activity should be recorded for handler-traced message.");

        await subscription.DisposeAsync();
    }

    [Fact]
    public async Task PublishAsync_RecordsMultipleActivities_ForMultiplePublishes()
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

        for (int publishIndex = 0; publishIndex < 3; publishIndex++)
        {
            await bus.PublishAsync(new TraceableMessage($"msg-{publishIndex}"), cancellationToken: TestContext.Current.CancellationToken);
        }

        int publishActivityCount;
        lock (capturedActivities)
        {
            publishActivityCount = capturedActivities.Count(
                activity => activity.OperationName == SynapseInstrumentationConstants.PublishActivityName);
        }

        publishActivityCount.ShouldBeGreaterThanOrEqualTo(3,
            "At least 3 synapse.publish activities should be recorded for 3 publishes.");
    }
}
