namespace Rymote.Synapse.Failure;

using Rymote.Synapse.Dispatch;

public sealed class DeadLetterFailurePolicy(DeadLetterDestination destination) : IFailurePolicy
{
    public DeadLetterDestination Destination { get; } = destination
        ?? throw new ArgumentNullException(nameof(destination));

    public Task<FailureDecision> OnFailureAsync(
        FailureContext context,
        CancellationToken cancellationToken) =>
        Task.FromResult(FailureDecision.DeadLetter);
}
