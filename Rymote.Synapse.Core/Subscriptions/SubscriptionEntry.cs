namespace Rymote.Synapse.Subscriptions;

using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Failure;

public sealed class SubscriptionEntry
{
    public required SubscriptionId Identifier { get; init; }
    public required DispatchPolicy Policy { get; init; }
    public required ISubscriptionDispatcher Dispatcher { get; init; }
    public IFailurePolicy? FailurePolicy { get; init; }
}
