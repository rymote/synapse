namespace Rymote.Synapse.Diagnostics;

public static class SynapseActivityNames
{
    public const string SourceName = "Rymote.Synapse";
    public const string Publish = "synapse.publish";
    public const string Dispatch = "synapse.dispatch";
    public const string Deliver = "synapse.deliver";
    public const string Failure = "synapse.failure";

    public const string TagType = "synapse.type";
    public const string TagMessageId = "synapse.message_id";
    public const string TagPartitionKey = "synapse.partition_key";
    public const string TagSubscriptionId = "synapse.subscription_id";
    public const string TagAttempt = "synapse.attempt";
    public const string TagTargetNode = "synapse.target_node";
    public const string TagFrameKind = "synapse.frame_kind";
    public const string TagErrorType = "synapse.error_type";
}
