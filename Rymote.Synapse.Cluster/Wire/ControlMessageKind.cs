namespace Rymote.Synapse.Cluster.Wire;

internal enum ControlMessageKind : byte
{
    SubscriptionUpdate = 0x01,
    SubscriptionSnapshot = 0x02
}
