namespace Rymote.Synapse.Tests.Core;

using global::MessagePack;
using global::Rymote.Synapse.Dispatch;
using global::Rymote.Synapse.Persistence.Memory;
using global::Rymote.Synapse.Serialization.MessagePack;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Xunit;

public class DeadLetterRouterTests
{
    [MessagePackObject(keyAsPropertyName: true)]
    public sealed record DemoEvent(string Value);

    [Fact]
    public async Task RouteAsync_ChannelDestination_RepublishesAsDeadLetterEnvelope()
    {
        ServiceProvider provider = BuildProvider();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        Subscription handler = bus.Subscribe<DemoEvent>((_, _, _) =>
            throw new InvalidOperationException("explicit failure"));

        TaskCompletionSource<DeadLetterEnvelope<DemoEvent>> received = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Subscription observer = bus.Subscribe<DeadLetterEnvelope<DemoEvent>>((envelope, context, cancellationToken) =>
        {
            received.TrySetResult(envelope.Payload);
            return Task.CompletedTask;
        });

        await bus.PublishAsync(new DemoEvent("payload"), cancellationToken: TestContext.Current.CancellationToken);

        DeadLetterEnvelope<DemoEvent> deadLetter =
            await received.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        deadLetter.Original.Payload.Value.ShouldBe("payload");
        deadLetter.DestinationName.ShouldBe("demo.dlq");

        await handler.DisposeAsync();
        await observer.DisposeAsync();
    }

    [Fact]
    public async Task RouteAsync_CustomDestination_InvokesProvidedHandler()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton(NullLoggerFactory.Instance);

        TaskCompletionSource<Envelope<object>> customCalled = new(TaskCreationOptions.RunContinuationsAsynchronously);

        services.AddSynapse()
            .UseMessagePackSerialization()
            .UseMemoryPersistence()
            .ConfigureMessageType<DemoEvent>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.AtLeastOnce(
                    MaxAttempts: 1,
                    Backoff: BackoffPolicy.Constant(TimeSpan.FromMilliseconds(5)),
                    DeadLetter: new DeadLetterDestination.Custom((env, ctx, ct) =>
                    {
                        customCalled.TrySetResult(env);
                        return Task.CompletedTask;
                    })));

        ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        Subscription handler = bus.Subscribe<DemoEvent>((_, _, _) =>
            throw new InvalidOperationException("custom destination"));

        await bus.PublishAsync(new DemoEvent("custom"), cancellationToken: TestContext.Current.CancellationToken);

        Envelope<object> envelope =
            await customCalled.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        envelope.Payload.ShouldBeAssignableTo<Envelope<DemoEvent>>();

        await handler.DisposeAsync();
    }

    [Fact]
    public void DeadLetterEnvelope_GenericType_DefaultPolicyIsFireAndForget()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton(NullLoggerFactory.Instance);
        services.AddSynapse();

        ServiceProvider provider = services.BuildServiceProvider();
        SynapseBusOptions options = provider.GetRequiredService<SynapseBusOptions>();

        MessageTypeOptions resolved = options.GetOrAdd(typeof(DeadLetterEnvelope<DemoEvent>));
        resolved.Dispatch.ShouldBeOfType<DispatchPolicy.FireAndForget>();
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
                    MaxAttempts: 2,
                    Backoff: BackoffPolicy.Constant(TimeSpan.FromMilliseconds(50)),
                    DeadLetter: new DeadLetterDestination.Channel("demo.dlq")));

        ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();
        return provider;
    }
}
