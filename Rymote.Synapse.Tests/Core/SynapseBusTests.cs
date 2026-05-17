namespace Rymote.Synapse.Tests.Core;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse.Dispatch;
using Shouldly;
using Xunit;

public class SynapseBusTests
{
    [Fact]
    public async Task PublishAsync_WithSynchronousPolicy_InvokesAllHandlersInOrder()
    {
        ServiceProvider provider = BuildProvider(synapse =>
            synapse.ConfigureMessageType<DemoEvent>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.Synchronous()));

        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        List<string> events = [];
        bus.Subscribe<DemoEvent>((envelope, context, cancellationToken) =>
        {
            events.Add($"first:{envelope.Payload.Value}");
            return Task.CompletedTask;
        });
        bus.Subscribe<DemoEvent>((envelope, context, cancellationToken) =>
        {
            events.Add($"second:{envelope.Payload.Value}");
            return Task.CompletedTask;
        });

        await bus.PublishAsync(new DemoEvent("alpha"), cancellationToken: TestContext.Current.CancellationToken);

        events.ShouldBe(["first:alpha", "second:alpha"]);
    }

    [Fact]
    public async Task PublishAsync_NoSubscribers_IsNoOp()
    {
        ServiceProvider provider = BuildProvider();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        await Should.NotThrowAsync(
            () => bus.PublishAsync(new DemoEvent("nobody"), cancellationToken: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Subscription_DisposeAsync_StopsInvocation()
    {
        ServiceProvider provider = BuildProvider();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        int seen = 0;
        Subscription subscription = bus.Subscribe<DemoEvent>(
            (envelope, context, cancellationToken) =>
            {
                Interlocked.Increment(ref seen);
                return Task.CompletedTask;
            });

        await bus.PublishAsync(new DemoEvent("first"), cancellationToken: TestContext.Current.CancellationToken);
        await subscription.DisposeAsync();
        await bus.PublishAsync(new DemoEvent("second"), cancellationToken: TestContext.Current.CancellationToken);

        seen.ShouldBe(1);
    }

    [Fact]
    public async Task PublishAsync_FireAndForget_BuffersAndReturnsBeforeHandlerCompletes()
    {
        TaskCompletionSource handlerGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource<string> handlerReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);

        ServiceProvider provider = BuildProvider(synapse =>
            synapse.ConfigureMessageType<DemoEvent>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.FireAndForget(Capacity: 16)));

        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        Subscription subscription = bus.Subscribe<DemoEvent>(
            async (envelope, context, cancellationToken) =>
            {
                handlerReceived.TrySetResult(envelope.Payload.Value);
                await handlerGate.Task;
            });

        Task publishTask = bus.PublishAsync(new DemoEvent("buffered"), cancellationToken: TestContext.Current.CancellationToken);
        publishTask.IsCompleted.ShouldBeTrue();

        string received = await handlerReceived.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);
        received.ShouldBe("buffered");

        handlerGate.SetResult();
        await subscription.DisposeAsync();
    }

    [Fact]
    public async Task DisposeAsync_StopsAllFireAndForgetReaderLoops()
    {
        ServiceProvider provider = BuildProvider(synapse =>
            synapse.ConfigureMessageType<DemoEvent>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.FireAndForget(Capacity: 16)));

        SynapseBus bus = (SynapseBus)provider.GetRequiredService<ISynapseBus>();

        Subscription firstSubscription = bus.Subscribe<DemoEvent>(
            (envelope, context, cancellationToken) => Task.CompletedTask);
        Subscription secondSubscription = bus.Subscribe<DemoEvent>(
            (envelope, context, cancellationToken) => Task.CompletedTask);

        await bus.PublishAsync(new DemoEvent("a"), cancellationToken: TestContext.Current.CancellationToken);

        await bus.DisposeAsync();

        await Should.ThrowAsync<ObjectDisposedException>(
            () => bus.PublishAsync(new DemoEvent("b"), cancellationToken: TestContext.Current.CancellationToken));

        Should.Throw<ObjectDisposedException>(
            () => bus.Subscribe<DemoEvent>((_, _, _) => Task.CompletedTask));

        // Idempotent dispose
        await bus.DisposeAsync();
    }

    private static ServiceProvider BuildProvider(
        Action<ISynapseBuilder>? configure = null)
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton(NullLoggerFactory.Instance);
        ISynapseBuilder builder = services.AddSynapse();
        configure?.Invoke(builder);
        return services.BuildServiceProvider();
    }

    public sealed record DemoEvent(string Value);
}
