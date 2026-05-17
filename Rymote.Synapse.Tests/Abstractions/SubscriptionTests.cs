namespace Rymote.Synapse.Tests.Abstractions;

using Rymote.Synapse.Failure;
using Shouldly;
using Xunit;

public class SubscriptionTests
{
    [Fact]
    public async Task DisposeAsync_InvokesDisposeCallback()
    {
        int callCount = 0;
        Subscription subscription = new(
            SubscriptionId.NewIdentity(),
            () =>
            {
                callCount++;
                return ValueTask.CompletedTask;
            });

        await subscription.DisposeAsync();

        callCount.ShouldBe(1);
    }

    [Fact]
    public async Task DisposeAsync_IsIdempotent()
    {
        int callCount = 0;
        Subscription subscription = new(
            SubscriptionId.NewIdentity(),
            () =>
            {
                callCount++;
                return ValueTask.CompletedTask;
            });

        await subscription.DisposeAsync();
        await subscription.DisposeAsync();

        callCount.ShouldBe(1);
    }

    [Fact]
    public void OnFailure_AttachesFailurePolicyAndReturnsSameInstance()
    {
        Subscription subscription = new(
            SubscriptionId.NewIdentity(),
            () => ValueTask.CompletedTask);

        IFailurePolicy policy = new StubFailurePolicy();
        Subscription returned = subscription.OnFailure(policy);

        returned.ShouldBeSameAs(subscription);
        subscription.FailurePolicy.ShouldBeSameAs(policy);
    }

    private sealed class StubFailurePolicy : IFailurePolicy
    {
        public Task<FailureDecision> OnFailureAsync(
            FailureContext context,
            CancellationToken cancellationToken) =>
            Task.FromResult(FailureDecision.Drop);
    }
}
