namespace Rymote.Synapse.Failure;

using Rymote.Synapse.Dispatch;

public sealed class CompositeRetryThenTerminalPolicy(
    RetryFailurePolicy retry,
    FailureDecision terminalDecision,
    DeadLetterDestination? destination) : IFailurePolicy
{
    public RetryFailurePolicy Retry { get; } = retry
        ?? throw new ArgumentNullException(nameof(retry));
    public FailureDecision TerminalDecision { get; } = terminalDecision;
    public DeadLetterDestination? Destination { get; } = destination;

    public Task<FailureDecision> OnFailureAsync(
        FailureContext context,
        CancellationToken cancellationToken) =>
        Task.FromResult(context.Attempt < Retry.MaxAttempts
            ? FailureDecision.Retry
            : TerminalDecision);
}
