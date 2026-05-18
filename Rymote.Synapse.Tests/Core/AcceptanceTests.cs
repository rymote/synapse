namespace Rymote.Synapse.Tests.Core;

using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Threading.Channels;
using global::Rymote.Synapse.Diagnostics;
using global::Rymote.Synapse.Persistence.Memory;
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

    [Fact]
    public async Task AtLeastOnce_EndToEnd_RetriesThenDeadLetters()
    {
        AtLeastOnceCollector collector = new();

        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton(NullLoggerFactory.Instance);
        services.AddSingleton(collector);

        services.AddSynapse(options => options.NodeIdentity = NodeIdentity.NewIdentity())
            .UseMessagePackSerialization()
            .UseMemoryPersistence(memory => memory.MaxLogSize = 1_000)
            .ConfigureMessageType<PaymentCaptured>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.AtLeastOnce(
                    MaxAttempts: 3,
                    Backoff: BackoffPolicy.Constant(TimeSpan.FromMilliseconds(20)),
                    DeadLetter: new DeadLetterDestination.Channel("payments.dlq")));

        ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        Subscription handler = bus.Subscribe<PaymentCaptured>((envelope, context, cancellationToken) =>
        {
            int attemptCount = collector.RecordAttempt(envelope.Payload.PaymentId);
            if (envelope.Payload.ShouldFail && attemptCount < 4)
            {
                throw new InvalidOperationException($"simulated failure for payment {envelope.Payload.PaymentId}");
            }
            collector.RecordSuccess(envelope.Payload);
            return Task.CompletedTask;
        });

        Subscription dlqObserver = bus.Subscribe<DeadLetterEnvelope<PaymentCaptured>>((envelope, context, cancellationToken) =>
        {
            collector.RecordDeadLetter(envelope.Payload);
            return Task.CompletedTask;
        });

        Guid happyId = Guid.CreateVersion7();
        Guid doomedId = Guid.CreateVersion7();

        await bus.PublishAsync(new PaymentCaptured(happyId, ShouldFail: false), cancellationToken: TestContext.Current.CancellationToken);
        await bus.PublishAsync(new PaymentCaptured(doomedId, ShouldFail: true), cancellationToken: TestContext.Current.CancellationToken);

        await collector.WaitForSuccess(happyId).WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await collector.WaitForDeadLetter(doomedId).WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        collector.AttemptsFor(happyId).ShouldBe(1);
        collector.AttemptsFor(doomedId).ShouldBe(3);
        collector.DeadLettered.ShouldContain(p => p.PaymentId == doomedId);

        await handler.DisposeAsync();
        await dlqObserver.DisposeAsync();
    }

    [MessagePack.MessagePackObject(keyAsPropertyName: true)]
    public sealed record PaymentCaptured(Guid PaymentId, bool ShouldFail);

    public sealed class AtLeastOnceCollector
    {
        private readonly object _gate = new();
        private readonly Dictionary<Guid, int> _attempts = new();
        private readonly Dictionary<Guid, TaskCompletionSource> _successWaiters = new();
        private readonly Dictionary<Guid, TaskCompletionSource> _deadLetterWaiters = new();

        public List<PaymentCaptured> Succeeded { get; } = new();
        public List<PaymentCaptured> DeadLettered { get; } = new();

        public int RecordAttempt(Guid id)
        {
            lock (_gate)
            {
                _attempts.TryGetValue(id, out int existing);
                _attempts[id] = existing + 1;
                return existing + 1;
            }
        }

        public void RecordSuccess(PaymentCaptured payment)
        {
            lock (_gate)
            {
                Succeeded.Add(payment);
                if (_successWaiters.TryGetValue(payment.PaymentId, out TaskCompletionSource? tcs))
                {
                    tcs.TrySetResult();
                }
            }
        }

        public void RecordDeadLetter(DeadLetterEnvelope<PaymentCaptured> envelope)
        {
            lock (_gate)
            {
                DeadLettered.Add(envelope.Original.Payload);
                if (_deadLetterWaiters.TryGetValue(envelope.Original.Payload.PaymentId, out TaskCompletionSource? tcs))
                {
                    tcs.TrySetResult();
                }
            }
        }

        public int AttemptsFor(Guid id)
        {
            lock (_gate)
            {
                return _attempts.TryGetValue(id, out int count) ? count : 0;
            }
        }

        public Task WaitForSuccess(Guid id)
        {
            lock (_gate)
            {
                if (Succeeded.Any(p => p.PaymentId == id)) return Task.CompletedTask;
                if (!_successWaiters.TryGetValue(id, out TaskCompletionSource? tcs))
                {
                    tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _successWaiters[id] = tcs;
                }
                return tcs.Task;
            }
        }

        public Task WaitForDeadLetter(Guid id)
        {
            lock (_gate)
            {
                if (DeadLettered.Any(p => p.PaymentId == id)) return Task.CompletedTask;
                if (!_deadLetterWaiters.TryGetValue(id, out TaskCompletionSource? tcs))
                {
                    tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _deadLetterWaiters[id] = tcs;
                }
                return tcs.Task;
            }
        }
    }
}
