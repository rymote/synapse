namespace Rymote.Synapse.Tests.Core.Registration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Xunit;

public class HandlerClassRegistrationTests
{
    [Fact]
    public async Task AddHandler_WithIEventHandlerImpl_DiscoversAndInvokesPerPublish()
    {
        SignalCollector collector = new();
        ServiceProvider provider = BuildProvider(
            services => services.AddSingleton(collector),
            synapse => synapse.AddHandler<MultiHandler>());

        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        await bus.PublishAsync(new EventA("alpha"), cancellationToken: TestContext.Current.CancellationToken);
        await bus.PublishAsync(new EventB(42), cancellationToken: TestContext.Current.CancellationToken);

        collector.SeenA.ShouldBe(["alpha"]);
        collector.SeenB.ShouldBe([42]);
    }

    [Fact]
    public async Task AddHandler_ResolvesFreshScopedDependencyPerPublish()
    {
        ServiceProvider provider = BuildProvider(
            services =>
            {
                services.AddScoped<ScopedCounter>();
                services.AddSingleton<SharedCounter>();
            },
            synapse => synapse.AddHandler<ScopedHandler>());

        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        await bus.PublishAsync(new EventA("first"), cancellationToken: TestContext.Current.CancellationToken);
        await bus.PublishAsync(new EventA("second"), cancellationToken: TestContext.Current.CancellationToken);

        provider.GetRequiredService<SharedCounter>().Total.ShouldBe(2);
    }

    private static ServiceProvider BuildProvider(
        Action<IServiceCollection> extraServices,
        Action<ISynapseBuilder> configureSynapse)
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton(NullLoggerFactory.Instance);
        extraServices(services);
        configureSynapse(services.AddSynapse());
        ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();
        return provider;
    }

    public sealed record EventA(string Value);
    public sealed record EventB(int Value);

    public sealed class SignalCollector
    {
        public List<string> SeenA { get; } = [];
        public List<int> SeenB { get; } = [];
    }

    public sealed class MultiHandler(SignalCollector collector)
        : IEventHandler<EventA>, IEventHandler<EventB>
    {
        public Task HandleAsync(Envelope<EventA> envelope, IEventContext context, CancellationToken cancellationToken)
        {
            collector.SeenA.Add(envelope.Payload.Value);
            return Task.CompletedTask;
        }

        public Task HandleAsync(Envelope<EventB> envelope, IEventContext context, CancellationToken cancellationToken)
        {
            collector.SeenB.Add(envelope.Payload.Value);
            return Task.CompletedTask;
        }
    }

    public sealed class SharedCounter
    {
        private int _total;
        public int Total => _total;
        public void Increment() => Interlocked.Increment(ref _total);
    }

    public sealed class ScopedCounter;

    public sealed class ScopedHandler(SharedCounter sharedCounter, ScopedCounter scopedCounter)
        : IEventHandler<EventA>
    {
        public Task HandleAsync(Envelope<EventA> envelope, IEventContext context, CancellationToken cancellationToken)
        {
            _ = scopedCounter;
            sharedCounter.Increment();
            return Task.CompletedTask;
        }
    }
}
