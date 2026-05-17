namespace Rymote.Synapse.Tests.Core;

using Rymote.Synapse.Failure;
using Shouldly;
using Xunit;

public class BackoffPolicyTests
{
    [Fact]
    public void Constant_ReturnsSameDelayEachAttempt()
    {
        IBackoffPolicy policy = BackoffPolicy.Constant(TimeSpan.FromMilliseconds(250));

        policy.GetDelay(1).ShouldBe(TimeSpan.FromMilliseconds(250));
        policy.GetDelay(10).ShouldBe(TimeSpan.FromMilliseconds(250));
    }

    [Fact]
    public void Linear_AddsIncrementCappedAtMaximum()
    {
        IBackoffPolicy policy = BackoffPolicy.Linear(
            initial: TimeSpan.FromMilliseconds(100),
            increment: TimeSpan.FromMilliseconds(50),
            maximum: TimeSpan.FromMilliseconds(300));

        policy.GetDelay(1).ShouldBe(TimeSpan.FromMilliseconds(100));
        policy.GetDelay(2).ShouldBe(TimeSpan.FromMilliseconds(150));
        policy.GetDelay(5).ShouldBe(TimeSpan.FromMilliseconds(300));
        policy.GetDelay(99).ShouldBe(TimeSpan.FromMilliseconds(300));
    }

    [Fact]
    public void Exponential_DoublesUntilMaximum()
    {
        IBackoffPolicy policy = BackoffPolicy.Exponential(
            initial: TimeSpan.FromMilliseconds(100),
            maximum: TimeSpan.FromMilliseconds(1000));

        policy.GetDelay(1).ShouldBe(TimeSpan.FromMilliseconds(100));
        policy.GetDelay(2).ShouldBe(TimeSpan.FromMilliseconds(200));
        policy.GetDelay(3).ShouldBe(TimeSpan.FromMilliseconds(400));
        policy.GetDelay(4).ShouldBe(TimeSpan.FromMilliseconds(800));
        policy.GetDelay(5).ShouldBe(TimeSpan.FromMilliseconds(1000));
        policy.GetDelay(99).ShouldBe(TimeSpan.FromMilliseconds(1000));
    }

    [Fact]
    public void ExponentialWithJitter_StaysWithinJitterRatioAroundExpected()
    {
        IBackoffPolicy policy = BackoffPolicy.ExponentialWithJitter(
            initial: TimeSpan.FromMilliseconds(100),
            maximum: TimeSpan.FromSeconds(10),
            factor: 2.0,
            jitterRatio: 0.2);

        for (int attempt = 1; attempt <= 5; attempt++)
        {
            TimeSpan delay = policy.GetDelay(attempt);
            double expectedBaseMilliseconds = 100.0 * Math.Pow(2.0, attempt - 1);
            double minimum = expectedBaseMilliseconds * 0.8;
            double maximum = expectedBaseMilliseconds * 1.2;
            delay.TotalMilliseconds.ShouldBeInRange(minimum, maximum);
        }
    }

    [Fact]
    public void GetDelay_AttemptLessThanOne_Throws()
    {
        IBackoffPolicy policy = BackoffPolicy.Constant(TimeSpan.FromMilliseconds(10));

        Should.Throw<ArgumentOutOfRangeException>(() => policy.GetDelay(0));
    }
}
