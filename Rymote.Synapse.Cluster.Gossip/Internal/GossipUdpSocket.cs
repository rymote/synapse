using System.Net;
using System.Net.Sockets;

namespace Rymote.Synapse.Cluster.Gossip.Internal;

internal sealed class GossipUdpSocket : IDisposable
{
    private readonly UdpClient _udpClient;
    private bool _isDisposed;

    public GossipUdpSocket(int gossipPort)
    {
        _udpClient = new UdpClient();
        _udpClient.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
        _udpClient.Client.Bind(new IPEndPoint(IPAddress.Any, gossipPort));
        _udpClient.Client.ReceiveBufferSize = 65536;
        _udpClient.Client.SendBufferSize = 65536;
    }

    public async Task SendAsync(byte[] datagram, IPEndPoint destination, CancellationToken cancellationToken)
    {
        await _udpClient.SendAsync(datagram, datagram.Length, destination).WaitAsync(cancellationToken)
            .ConfigureAwait(false);
    }

    public async Task<UdpReceiveResult> ReceiveAsync(CancellationToken cancellationToken)
    {
        return await _udpClient.ReceiveAsync(cancellationToken).ConfigureAwait(false);
    }

    public void Dispose()
    {
        if (_isDisposed)
        {
            return;
        }

        _isDisposed = true;
        _udpClient.Dispose();
    }
}
