namespace Rymote.Synapse.Tests.Core;

using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Threading.Channels;
using global::Rymote.Synapse.Diagnostics;
using global::Rymote.Synapse.Serialization.MessagePack;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse.Attributes;
using Rymote.Synapse.Dispatch;
using Shouldly;
using Xunit;

public class AcceptanceTests
{
    [Fact]
    public async Task EndToEnd_ThreeMessageTypes_ThreePolicies_ThreeRegistrationStyles()
    {
        Collector collector = new();

        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton(NullLoggerFactory.Instance);
        services.AddSingleton(collector);
        services.AddScoped<OrderEventsHandler>();

        services.AddSynapse(options => options.NodeIdentity = NodeIdentity.NewIdentity())
            .UseMessagePackSerialization()
            .ConfigureMessageType<OrderPlaced>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.Synchronous())
            .ConfigureMessageType<MetricSampled>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.FireAndForget(
                    Capacity: 1024,
                    FullMode: BoundedChannelFullMode.DropOldest))
            .ConfigureMessageType<CacheInvalidated>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.FireAndForget(Capacity: 64))
            .AddHandler<OrderEventsHandler>()
            .AddHandlersFromAssembly(typeof(AttributeMetricHandler).Assembly);

        ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        TaskCompletionSource cacheKeyReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Subscription cacheSub = bus.Subscribe<CacheInvalidated>((envelope, context, cancellationToken) =>
        {
            collector.CacheKeys.Add(envelope.Payload.Key);
            cacheKeyReceived.TrySetResult();
            return Task.CompletedTask;
        });

        List<Activity> recordedSpans = [];
        using ActivityListener spanListener = new()
        {
            ShouldListenTo = source => source.Name == SynapseActivityNames.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) =>
                ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                lock (recordedSpans)
                {
                    recordedSpans.Add(activity);
                }
            }
        };
        ActivitySource.AddActivityListener(spanListener);

        long publishCount = 0;
        using MeterListener meterListener = new()
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == SynapseMeterNames.MeterName
                    && instrument.Name == SynapseMeterNames.PublishCount)
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            }
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, measurement, tags, state) =>
            Interlocked.Add(ref publishCount, measurement));
        meterListener.Start();

        await bus.PublishAsync(new OrderPlaced(Guid.CreateVersion7(), 19.99m), cancellationToken: TestContext.Current.CancellationToken);
        await bus.PublishAsync(new MetricSampled("latency_ms", 42), cancellationToken: TestContext.Current.CancellationToken);
        await bus.PublishAsync(new CacheInvalidated("user:1"), cancellationToken: TestContext.Current.CancellationToken);

        TaskCompletionSource metricsReceived = collector.MetricReceived;
        await metricsReceived.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);
        await cacheKeyReceived.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);

        collector.Orders.Count.ShouldBe(1);
        collector.Orders[0].Amount.ShouldBe(19.99m);
        collector.Metrics.ShouldBe(["latency_ms=42"]);
        collector.CacheKeys.ShouldBe(["user:1"]);

        List<Activity> snapshot;
        lock (recordedSpans)
        {
            snapshot = new List<Activity>(recordedSpans);
        }
        snapshot.ShouldContain(activity => activity.OperationName == SynapseActivityNames.Publish);
        snapshot.ShouldContain(activity => activity.OperationName == SynapseActivityNames.Dispatch);

        publishCount.ShouldBeGreaterThanOrEqualTo(3);

        await cacheSub.DisposeAsync();
    }

    public sealed class Collector
    {
        public List<OrderPlaced> Orders { get; } = [];
        public List<string> Metrics { get; } = [];
        public List<string> CacheKeys { get; } = [];
        public TaskCompletionSource MetricReceived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed record OrderPlaced(Guid OrderId, decimal Amount);
    public sealed record MetricSampled(string Name, double Value);
    public sealed record CacheInvalidated(string Key);

    public sealed class OrderEventsHandler(Collector collector) : IEventHandler<OrderPlaced>
    {
        public Task HandleAsync(Envelope<OrderPlaced> envelope, IEventContext context, CancellationToken cancellationToken)
        {
            collector.Orders.Add(envelope.Payload);
            return Task.CompletedTask;
        }
    }

    public sealed class AttributeMetricHandler(Collector collector)
    {
        [SynapseHandler]
        public Task On(Envelope<MetricSampled> envelope, IEventContext context, CancellationToken cancellationToken)
        {
            collector.Metrics.Add($"{envelope.Payload.Name}={envelope.Payload.Value:F0}");
            collector.MetricReceived.TrySetResult();
            return Task.CompletedTask;
        }
    }
}
