namespace Rymote.Synapse.Subscriptions;

public sealed class SubscriptionChangeEventArgs(Type payloadType, bool added) : EventArgs
{
    public Type PayloadType { get; } = payloadType;
    public bool Added { get; } = added;
}
