namespace Rymote.Synapse.Tests.Core.Configuration;

using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse.Dispatch;
using Shouldly;
using Xunit;

public class ConfigureMessageTypeTests
{
    [Fact]
    public void ConfigureMessageType_SetsDispatchPolicyOnOptions()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton(NullLoggerFactory.Instance);

        services.AddSynapse()
            .ConfigureMessageType<DemoEvent>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.FireAndForget(
                    Capacity: 256, FullMode: BoundedChannelFullMode.DropOldest));

        ServiceProvider provider = services.BuildServiceProvider();
        SynapseBusOptions options = provider.GetRequiredService<SynapseBusOptions>();

        options.TryGet(typeof(DemoEvent), out MessageTypeOptions typeOptions).ShouldBeTrue();
        typeOptions.Dispatch.ShouldBeOfType<DispatchPolicy.FireAndForget>();
        DispatchPolicy.FireAndForget fireAndForget = (DispatchPolicy.FireAndForget)typeOptions.Dispatch;
        fireAndForget.Capacity.ShouldBe(256);
        fireAndForget.FullMode.ShouldBe(BoundedChannelFullMode.DropOldest);
    }

    [Fact]
    public async Task ConfigureMessageType_PolicyAppliesAtSubscribeTime()
    {
        ServiceCollection services = new();
        services.AddLogging();
        services.AddSingleton(NullLoggerFactory.Instance);

        services.AddSynapse()
            .ConfigureMessageType<DemoEvent>(typeOptions =>
                typeOptions.Dispatch = new DispatchPolicy.FireAndForget(Capacity: 8));

        ServiceProvider provider = services.BuildServiceProvider();
        ISynapseBus bus = provider.GetRequiredService<ISynapseBus>();

        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Subscription subscription = bus.Subscribe<DemoEvent>(async (_, _, _) => await gate.Task);

        Task publishTask = bus.PublishAsync(new DemoEvent("x"), cancellationToken: TestContext.Current.CancellationToken);
        publishTask.IsCompleted.ShouldBeTrue();

        gate.SetResult();
        await subscription.DisposeAsync();
    }

    public sealed record DemoEvent(string Value);
}
