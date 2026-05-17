namespace Rymote.Synapse.BackoffPolicies;

using Rymote.Synapse.Failure;

public sealed class ExponentialBackoffPolicy(TimeSpan initial, TimeSpan maximum, double factor)
    : IBackoffPolicy
{
    public TimeSpan GetDelay(int attempt)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);
        double milliseconds = initial.TotalMilliseconds * Math.Pow(factor, attempt - 1);
        double capped = Math.Min(milliseconds, maximum.TotalMilliseconds);
        return TimeSpan.FromMilliseconds(capped);
    }
}
