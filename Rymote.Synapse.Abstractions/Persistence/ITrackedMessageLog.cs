namespace Rymote.Synapse.Persistence;

public interface ITrackedMessageLog : IMessageLog
{
    LogPosition TrackSubscription(SubscriptionId subscriptionId);
    void UntrackSubscription(SubscriptionId subscriptionId);
}
