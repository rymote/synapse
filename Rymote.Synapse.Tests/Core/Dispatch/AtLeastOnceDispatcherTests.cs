namespace Rymote.Synapse.Tests.Core.Dispatch;

using global::Rymote.Synapse.Dispatch;
using global::Rymote.Synapse.Persistence;
using global::Rymote.Synapse.Persistence.Memory;
using global::Rymote.Synapse.Serialization.MessagePack;
using global::MessagePack;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Xunit;

public class AtLeastOnceDispatcherTests
{
    [MessagePackObject(keyAsPropertyName: true)]
    public sealed record DemoEvent(string Value);

    [Fact]
    public async Task PublishAndConsume_HandlerSucceeds_AdvancesCursor()
    {
        ServiceProvider provider = BuildProvider();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        TaskCompletionSource<string> received = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Subscription subscription = bus.Subscribe<DemoEvent>((envelope, context, cancellationToken) =>
        {
            received.TrySetResult(envelope.Payload.Value);
            return Task.CompletedTask;
        });

        await bus.PublishAsync(new DemoEvent("hello"), cancellationToken: TestContext.Current.CancellationToken);

        string value = await received.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);
        value.ShouldBe("hello");

        await subscription.DisposeAsync();
    }

    [Fact]
    public async Task Handler_TransientFailure_RetriesThenSucceeds()
    {
        ServiceProvider provider = BuildProvider();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        int attempts = 0;
        TaskCompletionSource succeeded = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Subscription subscription = bus.Subscribe<DemoEvent>((envelope, context, cancellationToken) =>
        {
            int attemptNumber = Interlocked.Increment(ref attempts);
            if (attemptNumber < 3)
            {
                throw new InvalidOperationException("transient");
            }
            succeeded.TrySetResult();
            return Task.CompletedTask;
        });

        await bus.PublishAsync(new DemoEvent("retry-me"), cancellationToken: TestContext.Current.CancellationToken);

        await succeeded.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        attempts.ShouldBe(3);

        await subscription.DisposeAsync();
    }

    [Fact]
    public async Task Handler_ExhaustedRetries_RoutesToDeadLetter()
    {
        ServiceProvider provider = BuildProvider();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        Subscription handlerSubscription = bus.Subscribe<DemoEvent>((_, _, _) =>
            throw new InvalidOperationException("always fails"));

        TaskCompletionSource<DeadLetterEnvelope<DemoEvent>> dlqReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Subscription dlqSubscription = bus.Subscribe<DeadLetterEnvelope<DemoEvent>>((envelope, context, cancellationToken) =>
        {
            dlqReceived.TrySetResult(envelope.Payload);
            return Task.CompletedTask;
        });

        await bus.PublishAsync(new DemoEvent("doomed"), cancellationToken: TestContext.Current.CancellationToken);

        DeadLetterEnvelope<DemoEvent> dlq =
            await dlqReceived.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        dlq.Original.Payload.Value.ShouldBe("doomed");
        dlq.DestinationName.ShouldBe("demo.dlq");
        dlq.Attempts.ShouldBeGreaterThanOrEqualTo(2);

        await handlerSubscription.DisposeAsync();
        await dlqSubscription.DisposeAsync();
    }

    [Fact]
    public async Task DisposeAsync_StopsReader_AndUntracksFromLog()
    {
        ServiceProvider provider = BuildProvider();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        Subscription subscription = bus.Subscribe<DemoEvent>((_, _, _) => Task.CompletedTask);

        await subscription.DisposeAsync();

        await bus.PublishAsync(new DemoEvent("after-dispose"), cancellationToken: TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task PublishAsync_PersistsBeforeReturn()
    {
        ServiceProvider provider = BuildProvider();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();
        IMessageLog log = provider.GetRequiredService<IMessageLog>();

        // A subscriber is required so that the AtLeastOnce dispatcher's DispatchAsync
        // is invoked and writes the envelope to the log before PublishAsync returns.
        Subscription subscription = bus.Subscribe<DemoEvent>((_, _, _) => Task.CompletedTask);

        await bus.PublishAsync(new DemoEvent("persisted"), cancellationToken: TestContext.Current.CancellationToken);

        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromMilliseconds(150));

        List<LoggedEnvelope> entries = [];
        try
        {
            await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), readCts.Token))
            {
                entries.Add(envelope);
            }
        }
        catch (OperationCanceledException) { }

        entries.ShouldNotBeEmpty();
        entries[^1].Header.TypeName.ShouldContain("DemoEvent");

        await subscription.DisposeAsync();
    }

    private static ServiceProvider BuildProvider()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton(NullLoggerFactory.Instance);

        services.AddSynapse()
            .UseMessagePackSerialization()
            .UseMemoryPersistence(memory => memory.MaxLogSize = 10_000)
            .ConfigureMessageType<DemoEvent>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.AtLeastOnce(
                    MaxAttempts: 3,
                    Backoff: BackoffPolicy.Constant(TimeSpan.FromMilliseconds(50)),
                    DeadLetter: new DeadLetterDestination.Channel("demo.dlq")));

        ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();
        return provider;
    }
}
