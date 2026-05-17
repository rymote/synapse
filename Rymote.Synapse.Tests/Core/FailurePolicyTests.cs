namespace Rymote.Synapse.Tests.Core;

using NSubstitute;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Failure;
using Shouldly;
using Xunit;

public class FailurePolicyTests
{
    private static FailureContext NewContext(int attempt = 1) => new()
    {
        TypeName = "T/v1",
        MessageId = Guid.CreateVersion7(),
        Attempt = attempt,
        Exception = new InvalidOperationException("boom"),
        EventContext = Substitute.For<IEventContext>()
    };

    [Fact]
    public async Task Rethrow_Returns_Rethrow()
    {
        FailureDecision decision = await FailurePolicy.Rethrow.OnFailureAsync(
            NewContext(), TestContext.Current.CancellationToken);
        decision.ShouldBe(FailureDecision.Rethrow);
    }

    [Fact]
    public async Task Drop_Returns_Drop()
    {
        FailureDecision decision = await FailurePolicy.Drop.OnFailureAsync(
            NewContext(), TestContext.Current.CancellationToken);
        decision.ShouldBe(FailureDecision.Drop);
    }

    [Fact]
    public async Task DeadLetter_Returns_DeadLetter()
    {
        IFailurePolicy policy = FailurePolicy.DeadLetter(new DeadLetterDestination.Channel("dlq"));
        FailureDecision decision = await policy.OnFailureAsync(
            NewContext(), TestContext.Current.CancellationToken);
        decision.ShouldBe(FailureDecision.DeadLetter);
    }

    [Fact]
    public async Task Retry_BelowMaxAttempts_Returns_Retry()
    {
        IFailurePolicy policy = FailurePolicy.Retry(maxAttempts: 3,
            BackoffPolicy.Constant(TimeSpan.FromMilliseconds(1)));

        (await policy.OnFailureAsync(NewContext(attempt: 1), TestContext.Current.CancellationToken))
            .ShouldBe(FailureDecision.Retry);
        (await policy.OnFailureAsync(NewContext(attempt: 2), TestContext.Current.CancellationToken))
            .ShouldBe(FailureDecision.Retry);
    }

    [Fact]
    public async Task Retry_AtMaxAttempts_Returns_Drop()
    {
        IFailurePolicy policy = FailurePolicy.Retry(maxAttempts: 3,
            BackoffPolicy.Constant(TimeSpan.FromMilliseconds(1)));

        FailureDecision decision = await policy.OnFailureAsync(
            NewContext(attempt: 3), TestContext.Current.CancellationToken);
        decision.ShouldBe(FailureDecision.Drop);
    }

    [Fact]
    public async Task ThenDeadLetter_Composite_RetriesThenDeadLetters()
    {
        IFailurePolicy policy = FailurePolicy
            .Retry(maxAttempts: 2, BackoffPolicy.Constant(TimeSpan.FromMilliseconds(1)))
            .ThenDeadLetter(new DeadLetterDestination.Channel("dlq"));

        (await policy.OnFailureAsync(NewContext(attempt: 1), TestContext.Current.CancellationToken))
            .ShouldBe(FailureDecision.Retry);
        (await policy.OnFailureAsync(NewContext(attempt: 2), TestContext.Current.CancellationToken))
            .ShouldBe(FailureDecision.DeadLetter);
    }

    [Fact]
    public async Task ThenDrop_Composite_RetriesThenDrops()
    {
        IFailurePolicy policy = FailurePolicy
            .Retry(maxAttempts: 2, BackoffPolicy.Constant(TimeSpan.FromMilliseconds(1)))
            .ThenDrop();

        (await policy.OnFailureAsync(NewContext(attempt: 1), TestContext.Current.CancellationToken))
            .ShouldBe(FailureDecision.Retry);
        (await policy.OnFailureAsync(NewContext(attempt: 2), TestContext.Current.CancellationToken))
            .ShouldBe(FailureDecision.Drop);
    }
}
