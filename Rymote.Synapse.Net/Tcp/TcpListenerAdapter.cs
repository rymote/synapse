namespace Rymote.Synapse.Net.Tcp;

using System.Buffers;
using System.Buffers.Binary;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Net.Configuration;
using Rymote.Synapse.Net.Framing;
using Rymote.Synapse.Net.Handshake;
using Rymote.Synapse.Networking;

internal sealed partial class TcpListenerAdapter : IListener
{
    private readonly TcpListener _listener;
    private readonly TcpTransportOptions _options;
    private readonly NodeIdentity _localIdentity;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ILogger _logger;
    private readonly CancellationTokenSource _stopSource = new();
    private int _disposed;

    public TcpListenerAdapter(
        TcpListener listener,
        TcpTransportOptions options,
        NodeIdentity localIdentity,
        ILoggerFactory loggerFactory)
    {
        _listener = listener;
        _options = options;
        _localIdentity = localIdentity;
        _loggerFactory = loggerFactory;
        _logger = loggerFactory.CreateLogger<TcpListenerAdapter>();
    }

    public async IAsyncEnumerable<IConnection> AcceptAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        using CancellationTokenSource linked =
            CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _stopSource.Token);

        while (!linked.IsCancellationRequested)
        {
            Socket socket;
            try
            {
                socket = await _listener.AcceptSocketAsync(linked.Token);
            }
            catch (OperationCanceledException)
            {
                yield break;
            }

            IConnection? connection = await TryHandshakeAsync(socket, linked.Token);
            if (connection is not null)
            {
                yield return connection;
            }
        }
    }

    private async Task<IConnection?> TryHandshakeAsync(Socket socket, CancellationToken cancellationToken)
    {
        SslStream? sslStream = null;
        try
        {
            socket.NoDelay = _options.NoDelay;
            NetworkStream networkStream = new(socket, ownsSocket: true);
            sslStream = new SslStream(networkStream, leaveInnerStreamOpen: false);

            await sslStream.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
            {
                ServerCertificate = _options.ServerCertificate,
                ClientCertificateRequired = true,
                EnabledSslProtocols = SslProtocols.Tls13,
                CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
                RemoteCertificateValidationCallback = _options.CertificateValidationCallback
            }, cancellationToken);

            HandshakeNegotiator.Result handshake = await PerformHandshakeAsync(
                sslStream, _options, _localIdentity, cancellationToken);

            return new TcpConnection(sslStream, _options, handshake.RemoteIdentity,
                handshake.NegotiatedMaxFrameSize, isInitiator: false,
                _loggerFactory.CreateLogger<TcpConnection>());
        }
        catch (Exception failure)
        {
            LogHandshakeFailed(_logger, failure);
            if (sslStream is not null)
            {
                try { await sslStream.DisposeAsync(); } catch { }
            }
            else
            {
                try { socket.Dispose(); } catch { }
            }
            return null;
        }
    }

    internal static async Task<HandshakeNegotiator.Result> PerformHandshakeAsync(
        SslStream sslStream,
        NetTransportOptions options,
        NodeIdentity localIdentity,
        CancellationToken cancellationToken)
    {
        return await HandshakeNegotiator.NegotiateAsync(
            options,
            localIdentity,
            sendControlFrame: async (payload, cancellationToken) =>
            {
                ArrayBufferWriter<byte> writer = new();
                FrameCodec.WriteFrame(writer, new Frame(FrameKind.Control, 0u, payload));
                await sslStream.WriteAsync(writer.WrittenMemory, cancellationToken);
                await sslStream.FlushAsync(cancellationToken);
            },
            receiveControlFrame: async cancellationToken =>
            {
                byte[] lengthBuffer = new byte[4];
                await sslStream.ReadExactlyAsync(lengthBuffer, cancellationToken);
                uint innerLength = BinaryPrimitives.ReadUInt32BigEndian(lengthBuffer);
                if (innerLength < 5 || innerLength > (uint)options.MaxFrameSize)
                {
                    throw new InvalidDataException($"Handshake frame length invalid: {innerLength}.");
                }
                byte[] inner = new byte[innerLength];
                await sslStream.ReadExactlyAsync(inner, cancellationToken);
                FrameKind kind = (FrameKind)inner[0];
                uint streamId = BinaryPrimitives.ReadUInt32BigEndian(inner.AsSpan(1, 4));
                byte[] payload = inner.AsSpan(5).ToArray();
                return new Frame(kind, streamId, payload);
            },
            cancellationToken);
    }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return ValueTask.CompletedTask;
        }
        _stopSource.Cancel();
        _listener.Stop();
        _stopSource.Dispose();
        return ValueTask.CompletedTask;
    }

    [LoggerMessage(EventId = 7101, Level = LogLevel.Warning,
        Message = "TCP listener: handshake failed; dropping connection.")]
    private static partial void LogHandshakeFailed(ILogger logger, Exception exception);
}
