using Rymote.Synapse;

namespace Rymote.Synapse.Cluster.Redis.Internal;

internal static class RedisKeyBuilder
{
    public static string MemberKey(string clusterName, NodeIdentity nodeIdentity) =>
        $"synapse:{clusterName}:members:{nodeIdentity.Value:N}";

    public static string MemberKeyPattern(string clusterName) =>
        $"synapse:{clusterName}:members:*";

    public static string MembershipEventsChannel(string clusterName) =>
        $"synapse:{clusterName}:membership-events";
}
