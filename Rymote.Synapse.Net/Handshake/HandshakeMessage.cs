namespace Rymote.Synapse.Net.Handshake;

using global::MessagePack;

[MessagePackObject]
public sealed class HandshakeMessage
{
    [Key(0)] public int ProtocolVersion { get; set; }
    [Key(1)] public byte[] NodeIdentity { get; set; } = [];
    [Key(2)] public List<string> Capabilities { get; set; } = [];
    [Key(3)] public int MaxFrameSize { get; set; }
}
