using MessagePack;

namespace Rymote.Synapse.Cluster.Wire;

[MessagePackObject]
internal sealed class SubscriptionSnapshot
{
    [Key(0)] public List<string> TypeNames { get; set; } = [];
    [Key(1)] public long Sequence { get; set; }
}
