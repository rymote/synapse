using MessagePack;

namespace Rymote.Synapse.Cluster.Gossip.Internal;

[MessagePackObject]
internal sealed class HeartbeatMessage
{
    [Key(0)]
    public Guid SenderIdentity { get; set; }

    [Key(1)]
    public string SenderEndPoint { get; set; } = "";

    [Key(2)]
    public List<HeartbeatPeerInfo> KnownPeers { get; set; } = [];

    [Key(3)]
    public List<string> SenderSubscriptions { get; set; } = [];

    [Key(4)]
    public long SentAtUnixMs { get; set; }
}
