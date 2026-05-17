namespace Rymote.Synapse.Failure;

public sealed class DropFailurePolicy : IFailurePolicy
{
    public static readonly DropFailurePolicy Instance = new();

    public Task<FailureDecision> OnFailureAsync(
        FailureContext context,
        CancellationToken cancellationToken) =>
        Task.FromResult(FailureDecision.Drop);
}
