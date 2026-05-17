namespace Rymote.Synapse.BackoffPolicies;

using Rymote.Synapse.Failure;

public sealed class LinearBackoffPolicy(TimeSpan initial, TimeSpan increment, TimeSpan maximum)
    : IBackoffPolicy
{
    public TimeSpan GetDelay(int attempt)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);
        long milliseconds = (long)initial.TotalMilliseconds
            + (long)increment.TotalMilliseconds * (attempt - 1);
        long capped = Math.Min(milliseconds, (long)maximum.TotalMilliseconds);
        return TimeSpan.FromMilliseconds(capped);
    }
}
