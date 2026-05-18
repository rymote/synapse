using MessagePack;

namespace Rymote.Synapse.Cluster.Gossip.Internal;

[MessagePackObject]
internal sealed class HeartbeatPeerInfo
{
    [Key(0)]
    public Guid Identity { get; set; }

    [Key(1)]
    public string EndPoint { get; set; } = "";
}
