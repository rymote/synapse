namespace Rymote.Synapse.Tests.Abstractions;

using System.Threading.Channels;
using Rymote.Synapse.Dispatch;
using Shouldly;
using Xunit;

public class DispatchPolicyTests
{
    [Fact]
    public void FireAndForget_HasDefaultCapacityAndWaitFullMode()
    {
        DispatchPolicy.FireAndForget policy = new();

        policy.Capacity.ShouldBe(1024);
        policy.FullMode.ShouldBe(BoundedChannelFullMode.Wait);
    }

    [Fact]
    public void Default_IsSynchronous()
    {
        DispatchPolicy.Default.ShouldBeOfType<DispatchPolicy.Synchronous>();
    }

    [Fact]
    public void Records_EqualByValue()
    {
        DispatchPolicy a = new DispatchPolicy.FireAndForget(Capacity: 100);
        DispatchPolicy b = new DispatchPolicy.FireAndForget(Capacity: 100);

        a.ShouldBe(b);
    }

    [Fact]
    public void DeadLetterDestination_ChannelEquality()
    {
        DeadLetterDestination first = new DeadLetterDestination.Channel("dlq.payments");
        DeadLetterDestination second = new DeadLetterDestination.Channel("dlq.payments");

        first.ShouldBe(second);
    }
}
