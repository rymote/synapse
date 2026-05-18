using System.Collections.Immutable;
using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Static;

internal sealed class StaticNodeDescriptor : INodeDescriptor
{
    public StaticNodeDescriptor(NodeIdentity identity, EndPoint endPoint)
    {
        Identity = identity;
        EndPoint = endPoint;
    }

    public NodeIdentity Identity { get; }
    public EndPoint EndPoint { get; }
    public NodeHealth Health => NodeHealth.Alive;
    public IReadOnlySet<string> Subscriptions => ImmutableHashSet<string>.Empty;
}
