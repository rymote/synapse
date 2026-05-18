using System.Net;
using Rymote.Synapse;

namespace Rymote.Synapse.Cluster.Static;

public sealed class StaticMembershipOptions
{
    public required NodeIdentity SelfIdentity { get; set; }
    public required EndPoint SelfEndPoint { get; set; }
    public required IList<StaticPeerDescriptor> Peers { get; set; }
}
