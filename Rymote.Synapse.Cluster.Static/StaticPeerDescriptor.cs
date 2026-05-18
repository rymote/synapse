using System.Net;
using Rymote.Synapse;

namespace Rymote.Synapse.Cluster.Static;

public sealed record StaticPeerDescriptor(NodeIdentity Identity, EndPoint EndPoint);
