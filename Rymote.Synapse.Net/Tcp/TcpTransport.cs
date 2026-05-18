namespace Rymote.Synapse.Net.Tcp;

using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Net.Configuration;
using Rymote.Synapse.Net.Handshake;
using Rymote.Synapse.Networking;

internal sealed class TcpTransport : ITransport
{
    private readonly TcpTransportOptions _options;
    private readonly NodeIdentity _localIdentity;
    private readonly ILoggerFactory _loggerFactory;

    public TcpTransport(TcpTransportOptions options, NodeIdentity localIdentity, ILoggerFactory loggerFactory)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _localIdentity = localIdentity;
        _loggerFactory = loggerFactory ?? throw new ArgumentNullException(nameof(loggerFactory));
    }

    public Task<IListener> ListenAsync(EndPoint endPoint, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endPoint);
        if (endPoint is not IPEndPoint ipEndPoint)
        {
            throw new ArgumentException("TCP transport requires IPEndPoint.", nameof(endPoint));
        }

        TcpListener tcpListener = new(ipEndPoint);
        tcpListener.Start();
        return Task.FromResult<IListener>(
            new TcpListenerAdapter(tcpListener, _options, _localIdentity, _loggerFactory));
    }

    public async Task<IConnection> ConnectAsync(EndPoint endPoint, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endPoint);
        if (endPoint is not IPEndPoint ipEndPoint)
        {
            throw new ArgumentException("TCP transport requires IPEndPoint.", nameof(endPoint));
        }

        Socket socket = new(ipEndPoint.AddressFamily, SocketType.Stream, ProtocolType.Tcp)
        {
            NoDelay = _options.NoDelay
        };
        await socket.ConnectAsync(ipEndPoint, cancellationToken);

        NetworkStream networkStream = new(socket, ownsSocket: true);
        SslStream sslStream = new(networkStream, leaveInnerStreamOpen: false);

        await sslStream.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
        {
            TargetHost = ipEndPoint.Address.ToString(),
            ClientCertificates = new X509CertificateCollection { _options.ClientCertificate },
            EnabledSslProtocols = SslProtocols.Tls13,
            CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
            RemoteCertificateValidationCallback = _options.CertificateValidationCallback
        }, cancellationToken);

        HandshakeNegotiator.Result handshake = await TcpListenerAdapter.PerformHandshakeAsync(
            sslStream, _options, _localIdentity, cancellationToken);

        return new TcpConnection(sslStream, _options, handshake.RemoteIdentity,
            handshake.NegotiatedMaxFrameSize, isInitiator: true,
            _loggerFactory.CreateLogger<TcpConnection>());
    }
}
