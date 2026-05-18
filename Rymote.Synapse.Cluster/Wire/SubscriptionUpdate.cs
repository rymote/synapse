using MessagePack;

namespace Rymote.Synapse.Cluster.Wire;

[MessagePackObject]
internal sealed class SubscriptionUpdate
{
    [Key(0)] public string TypeName { get; set; } = "";
    [Key(1)] public bool Added { get; set; }
    [Key(2)] public long Sequence { get; set; }
}
