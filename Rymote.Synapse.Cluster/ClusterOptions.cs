using System.Net;

namespace Rymote.Synapse.Cluster;

public sealed class ClusterOptions
{
    public TimeSpan InitialReconnectDelay { get; set; } = TimeSpan.FromSeconds(1);
    public TimeSpan MaxReconnectDelay { get; set; } = TimeSpan.FromSeconds(60);
    public int MaxReconnectAttempts { get; set; } = 10;
    public TimeSpan DeadPeerTimeout { get; set; } = TimeSpan.FromMinutes(5);
    public TimeSpan ConnectTimeout { get; set; } = TimeSpan.FromSeconds(10);
    public TimeSpan AtLeastOnceAckTimeout { get; set; } = TimeSpan.FromSeconds(30);

    public EndPoint? ListenEndPoint { get; set; }
}
