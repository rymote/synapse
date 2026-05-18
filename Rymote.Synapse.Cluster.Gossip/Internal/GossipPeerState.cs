using System.Collections.Immutable;
using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Gossip.Internal;

internal sealed class GossipPeerState
{
    public GossipPeerState(NodeIdentity identity, IPEndPoint endPoint, DateTimeOffset lastSeen)
    {
        Identity = identity;
        EndPoint = endPoint;
        LastSeen = lastSeen;
        Health = NodeHealth.Alive;
        Subscriptions = ImmutableHashSet<string>.Empty;
    }

    public NodeIdentity Identity { get; }
    public IPEndPoint EndPoint { get; set; }
    public DateTimeOffset LastSeen { get; set; }
    public NodeHealth Health { get; set; }
    public IReadOnlySet<string> Subscriptions { get; set; }
}
