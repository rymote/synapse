namespace Rymote.Synapse.Tests.Core.Registration;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse.Attributes;
using Shouldly;
using Xunit;

public class AttributeHandlerScannerTests
{
    [Fact]
    public async Task AddHandlersFromAssembly_DiscoversAndInvokesMethodMarkedSynapseHandler()
    {
        TouchLog log = new();
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton(NullLoggerFactory.Instance);
        services.AddSingleton(log);
        services.AddSynapse()
            .AddHandlersFromAssembly(typeof(AttributeHandlers).Assembly);

        ServiceProvider provider = services.BuildServiceProvider();
        provider.ActivateSynapse();

        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();
        await bus.PublishAsync(new AttributeEventA("hello"), cancellationToken: TestContext.Current.CancellationToken);
        await bus.PublishAsync(new AttributeEventB(99), cancellationToken: TestContext.Current.CancellationToken);

        log.SeenA.ShouldBe(["hello"]);
        log.SeenB.ShouldBe([99]);
    }

    public sealed class TouchLog
    {
        public List<string> SeenA { get; } = [];
        public List<int> SeenB { get; } = [];
    }

    public sealed class AttributeHandlers(TouchLog log)
    {
        [SynapseHandler]
        public Task On(Envelope<AttributeEventA> envelope, IEventContext context, CancellationToken cancellationToken)
        {
            log.SeenA.Add(envelope.Payload.Value);
            return Task.CompletedTask;
        }

        [SynapseHandler]
        public Task On(Envelope<AttributeEventB> envelope, IEventContext context, CancellationToken cancellationToken)
        {
            log.SeenB.Add(envelope.Payload.Value);
            return Task.CompletedTask;
        }
    }

    public sealed record AttributeEventA(string Value);
    public sealed record AttributeEventB(int Value);
}
