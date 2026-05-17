namespace Rymote.Synapse.Failure;

public interface IFailurePolicy
{
    Task<FailureDecision> OnFailureAsync(
        FailureContext context,
        CancellationToken cancellationToken);
}
