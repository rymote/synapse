using System.Net;
using Rymote.Synapse;

namespace Rymote.Synapse.Cluster.Gossip;

public sealed record GossipSeed(NodeIdentity Identity, EndPoint EndPoint);
