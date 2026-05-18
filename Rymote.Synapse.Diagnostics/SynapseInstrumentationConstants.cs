namespace Rymote.Synapse.Diagnostics;

public static class SynapseInstrumentationConstants
{
    public const string SourceName = "Rymote.Synapse";
    public const string SourceVersion = "1.0.0";
    public const string MeterName = "Rymote.Synapse";

    public const string TypeNameTag = "synapse.type_name";
    public const string MessageIdTag = "synapse.message_id";
    public const string DispatchPolicyTag = "synapse.dispatch_policy";
    public const string PartitionKeyTag = "synapse.partition_key";
    public const string ClusterRoutedTag = "synapse.cluster_routed";
    public const string SubscriptionIdTag = "synapse.subscription_id";
    public const string AttemptTag = "synapse.attempt";
    public const string OutcomeTag = "synapse.outcome";
    public const string PeerIdentityTag = "synapse.peer_identity";
    public const string PolicyTag = "synapse.policy";
    public const string SourcePeerIdentityTag = "synapse.source_peer_identity";

    public const string PublishActivityName = "synapse.publish";
    public const string HandlerActivityName = "synapse.handler";
    public const string ClusterSendActivityName = "synapse.cluster.send";
    public const string ClusterReceiveActivityName = "synapse.cluster.receive";
}
