using Rymote.Synapse.Persistence;
using Rymote.Synapse.Persistence.File.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Persistence.File;

public class TailNotifierTests
{
    [Fact]
    public async Task WaitAsync_WithFreshPosition_ReturnsImmediately()
    {
        TailNotifier notifier = new();
        notifier.Publish(new LogPosition(100));

        LogPosition observed = await notifier.WaitAsync(new LogPosition(50), TestContext.Current.CancellationToken);

        observed.Value.ShouldBeGreaterThanOrEqualTo(100ul);
    }

    [Fact]
    public async Task WaitAsync_BlocksUntilPublish()
    {
        TailNotifier notifier = new();
        Task<LogPosition> waiter = notifier.WaitAsync(new LogPosition(0), TestContext.Current.CancellationToken);

        await Task.Delay(20, TestContext.Current.CancellationToken);
        waiter.IsCompleted.ShouldBeFalse();

        notifier.Publish(new LogPosition(42));
        LogPosition result = await waiter;
        result.Value.ShouldBeGreaterThanOrEqualTo(42ul);
    }

    [Fact]
    public async Task WaitAsync_ObservesLatestPosition()
    {
        TailNotifier notifier = new();
        notifier.Publish(new LogPosition(10));
        notifier.Publish(new LogPosition(20));
        notifier.Publish(new LogPosition(30));

        LogPosition observed = await notifier.WaitAsync(new LogPosition(5), TestContext.Current.CancellationToken);

        observed.Value.ShouldBe(30ul);
    }
}
