namespace Rymote.Synapse.Failure;

using Rymote.Synapse.Dispatch;

public sealed class RetryFailurePolicy : IRetryFailurePolicyBuilder
{
    public RetryFailurePolicy(int maxAttempts, IBackoffPolicy backoff)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxAttempts, 1);
        ArgumentNullException.ThrowIfNull(backoff);
        MaxAttempts = maxAttempts;
        Backoff = backoff;
    }

    public int MaxAttempts { get; }
    public IBackoffPolicy Backoff { get; }

    public Task<FailureDecision> OnFailureAsync(
        FailureContext context,
        CancellationToken cancellationToken) =>
        Task.FromResult(context.Attempt < MaxAttempts
            ? FailureDecision.Retry
            : FailureDecision.Drop);

    public IFailurePolicy ThenDeadLetter(DeadLetterDestination destination)
    {
        ArgumentNullException.ThrowIfNull(destination);
        return new CompositeRetryThenTerminalPolicy(this, FailureDecision.DeadLetter, destination);
    }

    public IFailurePolicy ThenDrop() =>
        new CompositeRetryThenTerminalPolicy(this, FailureDecision.Drop, destination: null);
}
