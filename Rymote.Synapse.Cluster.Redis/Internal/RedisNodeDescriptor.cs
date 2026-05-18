using System.Collections.Immutable;
using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Redis.Internal;

internal sealed class RedisNodeDescriptor : INodeDescriptor
{
    public RedisNodeDescriptor(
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

    public static RedisNodeDescriptor FromHash(
        NodeIdentity identity,
        string endpointString,
        IEnumerable<string> subscriptions)
    {
        EndPoint endPoint = ParseEndPoint(endpointString);
        IReadOnlySet<string> subscriptionSet = subscriptions.ToImmutableHashSet();
        return new RedisNodeDescriptor(identity, endPoint, NodeHealth.Alive, subscriptionSet);
    }

    private static EndPoint ParseEndPoint(string endpointString)
    {
        int colonIndex = endpointString.LastIndexOf(':');
        if (colonIndex >= 0
            && int.TryParse(endpointString.AsSpan(colonIndex + 1), out int port)
            && IPAddress.TryParse(endpointString.AsSpan(0, colonIndex), out IPAddress? address))
        {
            return new IPEndPoint(address, port);
        }

        return new DnsEndPoint(endpointString, 0);
    }
}
