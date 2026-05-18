using Rymote.Synapse.Cluster;
using Rymote.Synapse.Cluster.Peer;

namespace Rymote.Synapse.AspNetCore.Internal;

internal static class SynapseHealthStatusEvaluator
{
    private const string HealthyStatus = "healthy";
    private const string DegradedStatus = "degraded";
    private const string UnhealthyStatus = "unhealthy";

    public static SynapseHealthDocument Evaluate(ClusterManager? manager)
    {
        if (manager is null)
        {
            return new SynapseHealthDocument
            {
                SelfIdentity = null,
                PeerCount = 0,
                Peers = [],
                Status = HealthyStatus
            };
        }

        IEnumerable<(NodeIdentity Identity, ClusterPeerState State)> peerTuples =
            manager.Peers.Values.Select(peer => (peer.RemoteIdentity, peer.State));

        return Evaluate(manager.Peers.Keys.FirstOrDefault(), peerTuples);
    }

    public static SynapseHealthDocument Evaluate(
        NodeIdentity selfIdentity,
        IEnumerable<(NodeIdentity Identity, ClusterPeerState State)> peers)
    {
        List<SynapsePeerHealthEntry> entries = [];
        string aggregatedStatus = HealthyStatus;

        foreach ((NodeIdentity peerIdentity, ClusterPeerState peerState) in peers)
        {
            entries.Add(new SynapsePeerHealthEntry
            {
                Identity = peerIdentity.Value.ToString("N"),
                State = peerState.ToString().ToLowerInvariant()
            });

            string peerStatus = ClassifyState(peerState);
            aggregatedStatus = WorstStatus(aggregatedStatus, peerStatus);
        }

        return new SynapseHealthDocument
        {
            SelfIdentity = selfIdentity.Value == Guid.Empty ? null : selfIdentity.Value.ToString("N"),
            PeerCount = entries.Count,
            Peers = entries,
            Status = aggregatedStatus
        };
    }

    private static string ClassifyState(ClusterPeerState state) =>
        state switch
        {
            ClusterPeerState.Dead => UnhealthyStatus,
            ClusterPeerState.Disconnected or ClusterPeerState.Reconnecting => DegradedStatus,
            _ => HealthyStatus
        };

    private static string WorstStatus(string current, string candidate)
    {
        if (candidate == UnhealthyStatus) return UnhealthyStatus;
        if (candidate == DegradedStatus && current == HealthyStatus) return DegradedStatus;
        return current;
    }
}
