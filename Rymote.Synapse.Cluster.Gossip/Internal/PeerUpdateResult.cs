namespace Rymote.Synapse.Cluster.Gossip.Internal;

internal enum PeerUpdateResult
{
    NewlyAdded,
    HeartbeatRefreshed,
    RecoveredToAlive
}
