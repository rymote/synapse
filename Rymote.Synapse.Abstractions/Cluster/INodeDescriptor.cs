namespace Rymote.Synapse.Cluster;

using System.Net;

public interface INodeDescriptor
{
    NodeIdentity Identity { get; }
    EndPoint EndPoint { get; }
    NodeHealth Health { get; }
    IReadOnlySet<string> Subscriptions { get; }
}
