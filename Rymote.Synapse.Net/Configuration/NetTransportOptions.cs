namespace Rymote.Synapse.Net.Configuration;

public abstract class NetTransportOptions
{
    public int MaxFrameSize { get; set; } = 64 * 1024 * 1024;
    public TimeSpan KeepAliveInterval { get; set; } = TimeSpan.FromSeconds(5);
    public int MaxMissedHeartbeats { get; set; } = 3;
    public TimeSpan HandshakeTimeout { get; set; } = TimeSpan.FromSeconds(10);
    public int ProtocolVersion { get; init; } = 1;
    public int MaxStreamReceiveBuffer { get; set; } = 64;
}
