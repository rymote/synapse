using System.Net;
using Rymote.Synapse;

namespace Rymote.Synapse.Cluster.Redis;

public sealed class RedisMembershipOptions
{
    public required string ConfigurationString { get; set; }
    public required string ClusterName { get; set; } = "default";
    public required NodeIdentity SelfIdentity { get; set; }
    public required EndPoint SelfEndPoint { get; set; }
    public int HeartbeatIntervalSeconds { get; set; } = 5;
    public int HeartbeatTtlSeconds { get; set; } = 15;
}
