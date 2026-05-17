namespace Rymote.Synapse.BackoffPolicies;

using Rymote.Synapse.Failure;

public sealed class ConstantBackoffPolicy(TimeSpan delay) : IBackoffPolicy
{
    public TimeSpan GetDelay(int attempt)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);
        return delay;
    }
}
