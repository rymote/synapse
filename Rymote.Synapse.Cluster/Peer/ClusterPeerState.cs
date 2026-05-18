namespace Rymote.Synapse.Cluster.Peer;

internal enum ClusterPeerState
{
    Initial,
    Connecting,
    Connected,
    Disconnected,
    Reconnecting,
    Dead
}
