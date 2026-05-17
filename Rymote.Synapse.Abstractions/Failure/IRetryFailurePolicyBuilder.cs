namespace Rymote.Synapse.Failure;

using Rymote.Synapse.Dispatch;

public interface IRetryFailurePolicyBuilder : IFailurePolicy
{
    IFailurePolicy ThenDeadLetter(DeadLetterDestination destination);
    IFailurePolicy ThenDrop();
}
