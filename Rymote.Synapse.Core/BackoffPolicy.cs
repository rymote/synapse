namespace Rymote.Synapse;

using Rymote.Synapse.BackoffPolicies;
using Rymote.Synapse.Failure;

public static class BackoffPolicy
{
    public static IBackoffPolicy Constant(TimeSpan delay) =>
        new ConstantBackoffPolicy(delay);

    public static IBackoffPolicy Linear(TimeSpan initial, TimeSpan increment, TimeSpan maximum) =>
        new LinearBackoffPolicy(initial, increment, maximum);

    public static IBackoffPolicy Exponential(TimeSpan initial, TimeSpan maximum, double factor = 2.0) =>
        new ExponentialBackoffPolicy(initial, maximum, factor);

    public static IBackoffPolicy ExponentialWithJitter(
        TimeSpan initial,
        TimeSpan maximum,
        double factor = 2.0,
        double jitterRatio = 0.2) =>
        new ExponentialJitterBackoffPolicy(initial, maximum, factor, jitterRatio);
}
