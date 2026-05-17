namespace Rymote.Synapse.Diagnostics;

public static class SynapseMeterNames
{
    public const string MeterName = "Rymote.Synapse";
    public const string PublishCount = "synapse.publish.count";
    public const string DispatchCount = "synapse.dispatch.count";
    public const string DispatchFailures = "synapse.dispatch.failures";
    public const string QueueDrops = "synapse.queue.drops";
    public const string DeadLetterCount = "synapse.deadletter.count";
    public const string QueueDepth = "synapse.queue.depth";
    public const string ClusterNodesAlive = "synapse.cluster.nodes.alive";
    public const string PublishLatency = "synapse.publish.latency";
    public const string DispatchLatency = "synapse.dispatch.latency";
}
