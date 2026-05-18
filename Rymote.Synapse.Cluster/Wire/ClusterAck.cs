using MessagePack;

namespace Rymote.Synapse.Cluster.Wire;

[MessagePackObject]
internal sealed class ClusterAck
{
    [Key(0)] public byte[] MessageId { get; set; } = [];
    [Key(1)] public byte Outcome { get; set; }
}
