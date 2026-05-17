namespace Rymote.Synapse.Dispatch;

using Microsoft.Extensions.Logging;
using Rymote.Synapse.Failure;
using Rymote.Synapse.Internal;

public sealed class DispatcherFactory(
    HandlerInvoker invoker,
    ILoggerFactory loggerFactory)
{
    public ISubscriptionDispatcher Create(
        SubscriptionId identifier,
        DispatchPolicy policy,
        Func<object, IEventContext, CancellationToken, Task> handler,
        IFailurePolicy? subscriptionFailurePolicy,
        DeadLetterSink? deadLetterSink)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentNullException.ThrowIfNull(handler);

        IFailurePolicy effectiveFailurePolicy =
            subscriptionFailurePolicy ?? DefaultFailurePolicyFor(policy);

        return policy switch
        {
            DispatchPolicy.Synchronous => new SynchronousDispatcher(
                identifier, handler, effectiveFailurePolicy, invoker, deadLetterSink),

            DispatchPolicy.FireAndForget fireAndForget => new FireAndForgetDispatcher(
                identifier, handler, fireAndForget,
                effectiveFailurePolicy, invoker,
                loggerFactory.CreateLogger<FireAndForgetDispatcher>(),
                deadLetterSink),

            DispatchPolicy.AtLeastOnce => throw new NotSupportedException(
                "AtLeastOnce dispatch policy requires Rymote.Synapse.Persistence (Slice 2)."),

            _ => throw new NotSupportedException($"Unsupported dispatch policy: {policy.GetType()}.")
        };
    }

    private static IFailurePolicy DefaultFailurePolicyFor(DispatchPolicy policy) => policy switch
    {
        DispatchPolicy.Synchronous => FailurePolicy.Rethrow,
        DispatchPolicy.FireAndForget => FailurePolicy
            .Retry(maxAttempts: 3, BackoffPolicy.Exponential(
                initial: TimeSpan.FromMilliseconds(100),
                maximum: TimeSpan.FromSeconds(5)))
            .ThenDrop(),
        _ => FailurePolicy.Rethrow
    };
}
