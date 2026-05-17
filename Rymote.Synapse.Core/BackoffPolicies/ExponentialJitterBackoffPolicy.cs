namespace Rymote.Synapse.BackoffPolicies;

using Rymote.Synapse.Failure;

public sealed class ExponentialJitterBackoffPolicy : IBackoffPolicy
{
    private readonly TimeSpan _initial;
    private readonly TimeSpan _maximum;
    private readonly double _factor;
    private readonly double _jitterRatio;

    public ExponentialJitterBackoffPolicy(
        TimeSpan initial,
        TimeSpan maximum,
        double factor,
        double jitterRatio)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(jitterRatio);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(jitterRatio, 1.0);

        _initial = initial;
        _maximum = maximum;
        _factor = factor;
        _jitterRatio = jitterRatio;
    }

    public TimeSpan GetDelay(int attempt)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);

        double baseMilliseconds = _initial.TotalMilliseconds * Math.Pow(_factor, attempt - 1);
        double range = baseMilliseconds * _jitterRatio;
        double jitter = (Random.Shared.NextDouble() * 2.0 - 1.0) * range;
        double withJitter = baseMilliseconds + jitter;
        double capped = Math.Min(withJitter, _maximum.TotalMilliseconds);
        return TimeSpan.FromMilliseconds(Math.Max(0, capped));
    }
}
