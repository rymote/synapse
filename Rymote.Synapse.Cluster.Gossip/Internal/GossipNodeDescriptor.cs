using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Gossip.Internal;

internal sealed class GossipNodeDescriptor : INodeDescriptor
{
    public GossipNodeDescriptor(
        NodeIdentity identity,
        EndPoint endPoint,
        NodeHealth health,
        IReadOnlySet<string> subscriptions)
    {
        Identity = identity;
        EndPoint = endPoint;
        Health = health;
        Subscriptions = subscriptions;
    }

    public NodeIdentity Identity { get; }
    public EndPoint EndPoint { get; }
    public NodeHealth Health { get; }
    public IReadOnlySet<string> Subscriptions { get; }
}
