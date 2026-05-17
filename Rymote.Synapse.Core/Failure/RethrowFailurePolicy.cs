namespace Rymote.Synapse.Failure;

public sealed class RethrowFailurePolicy : IFailurePolicy
{
    public static readonly RethrowFailurePolicy Instance = new();

    public Task<FailureDecision> OnFailureAsync(
        FailureContext context,
        CancellationToken cancellationToken) =>
        Task.FromResult(FailureDecision.Rethrow);
}
