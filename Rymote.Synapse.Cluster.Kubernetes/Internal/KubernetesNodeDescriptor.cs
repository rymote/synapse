using System.Collections.Immutable;
using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Kubernetes.Internal;

internal sealed class KubernetesNodeDescriptor : INodeDescriptor
{
    public KubernetesNodeDescriptor(NodeIdentity identity, IPEndPoint endPoint)
    {
        Identity = identity;
        EndPoint = endPoint;
    }

    public NodeIdentity Identity { get; }
    public EndPoint EndPoint { get; }
    public NodeHealth Health => NodeHealth.Alive;
    public IReadOnlySet<string> Subscriptions => ImmutableHashSet<string>.Empty;
}
