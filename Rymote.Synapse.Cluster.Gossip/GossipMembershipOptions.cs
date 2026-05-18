using System.Net;
using Rymote.Synapse;

namespace Rymote.Synapse.Cluster.Gossip;

public sealed class GossipMembershipOptions
{
    public NodeIdentity? SelfIdentity { get; set; }

    public required EndPoint SelfEndPoint { get; set; }

    public int GossipPort { get; set; } = 7946;

    public string DataDirectory { get; set; } = "./gossip-state";

    public List<GossipSeed> Peers { get; set; } = [];

    public double HeartbeatIntervalSeconds { get; set; } = 1.0;

    public double SuspectAfterSeconds { get; set; } = 5.0;

    public double DeadAfterSeconds { get; set; } = 15.0;
}
