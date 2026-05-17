namespace Rymote.Synapse;

using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Failure;

public static class FailurePolicy
{
    public static IFailurePolicy Rethrow => RethrowFailurePolicy.Instance;
    public static IFailurePolicy Drop => DropFailurePolicy.Instance;

    public static IFailurePolicy DeadLetter(DeadLetterDestination destination) =>
        new DeadLetterFailurePolicy(destination);

    public static IRetryFailurePolicyBuilder Retry(int maxAttempts, IBackoffPolicy backoff) =>
        new RetryFailurePolicy(maxAttempts, backoff);
}
