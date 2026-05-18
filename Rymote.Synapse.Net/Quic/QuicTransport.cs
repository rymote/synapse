namespace Rymote.Synapse.Net.Quic;

#pragma warning disable CA1416

using System.Buffers;
using System.Net;
using System.Net.Quic;
using System.Net.Security;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Net.Configuration;
using Rymote.Synapse.Net.Framing;
using Rymote.Synapse.Net.Handshake;
using Rymote.Synapse.Networking;

internal sealed class QuicTransport : ITransport
{
    private readonly QuicTransportOptions _options;
    private readonly NodeIdentity _localIdentity;
    private readonly ILoggerFactory _loggerFactory;

    public QuicTransport(QuicTransportOptions options, NodeIdentity localIdentity, ILoggerFactory loggerFactory)
    {
        if (!QuicListener.IsSupported || !QuicConnection.IsSupported)
        {
            throw new PlatformNotSupportedException(
                "System.Net.Quic is not supported on this platform. Requires Windows 11+/Server 2022+ or Linux with msquic.");
        }

        _options = options;
        _localIdentity = localIdentity;
        _loggerFactory = loggerFactory;
    }

    public async Task<IListener> ListenAsync(EndPoint endPoint, CancellationToken cancellationToken)
    {
        if (endPoint is not IPEndPoint ipEndPoint)
        {
            throw new ArgumentException("QUIC transport requires IPEndPoint.", nameof(endPoint));
        }

        QuicListenerOptions listenerOptions = new()
        {
            ListenEndPoint = ipEndPoint,
            ApplicationProtocols = _options.ApplicationProtocols
                .Select(protocol => new SslApplicationProtocol(protocol)).ToList(),
            ConnectionOptionsCallback = (_, _, _) => ValueTask.FromResult(new QuicServerConnectionOptions
            {
                DefaultStreamErrorCode = 0,
                DefaultCloseErrorCode = 0,
                ServerAuthenticationOptions = new SslServerAuthenticationOptions
                {
                    ServerCertificate = _options.ServerCertificate,
                    ClientCertificateRequired = true,
                    ApplicationProtocols = _options.ApplicationProtocols
                        .Select(protocol => new SslApplicationProtocol(protocol)).ToList(),
                    RemoteCertificateValidationCallback = _options.CertificateValidationCallback
                }
            })
        };

        QuicListener listener = await QuicListener.ListenAsync(listenerOptions, cancellationToken);
        return new QuicListenerAdapter(listener, _options, _localIdentity, _loggerFactory);
    }

    public async Task<IConnection> ConnectAsync(EndPoint endPoint, CancellationToken cancellationToken)
    {
        if (endPoint is not IPEndPoint ipEndPoint)
        {
            throw new ArgumentException("QUIC transport requires IPEndPoint.", nameof(endPoint));
        }

        QuicClientConnectionOptions clientOptions = new()
        {
            RemoteEndPoint = ipEndPoint,
            DefaultStreamErrorCode = 0,
            DefaultCloseErrorCode = 0,
            ClientAuthenticationOptions = new SslClientAuthenticationOptions
            {
                TargetHost = ipEndPoint.Address.ToString(),
                ApplicationProtocols = _options.ApplicationProtocols
                    .Select(protocol => new SslApplicationProtocol(protocol)).ToList(),
                ClientCertificates = new System.Security.Cryptography.X509Certificates.X509CertificateCollection
                {
                    _options.ClientCertificate
                },
                RemoteCertificateValidationCallback = _options.CertificateValidationCallback
            }
        };

        QuicConnection connection = await QuicConnection.ConnectAsync(clientOptions, cancellationToken);
        QuicStream controlStream = await connection.OpenOutboundStreamAsync(QuicStreamType.Bidirectional, cancellationToken);

        HandshakeNegotiator.Result result = await HandshakeNegotiator.NegotiateAsync(
            _options,
            _localIdentity,
            sendControlFrame: async (payload, ct) =>
            {
                ArrayBufferWriter<byte> writer = new();
                FrameCodec.WriteFrame(writer, new Frame(FrameKind.Control, 0u, payload));
                await controlStream.WriteAsync(writer.WrittenMemory, ct);
                await controlStream.FlushAsync(ct);
            },
            receiveControlFrame: async ct =>
            {
                byte[] lengthBuffer = new byte[4];
                await controlStream.ReadExactlyAsync(lengthBuffer, ct);
                uint innerLength = System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(lengthBuffer);
                byte[] inner = new byte[innerLength];
                await controlStream.ReadExactlyAsync(inner, ct);
                FrameKind kind = (FrameKind)inner[0];
                uint streamId = System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(inner.AsSpan(1, 4));
                return new Frame(kind, streamId, inner.AsSpan(5).ToArray());
            },
            cancellationToken);

        return new QuicConnectionAdapter(connection, _options, result.RemoteIdentity,
            result.NegotiatedMaxFrameSize, controlStream,
            _loggerFactory.CreateLogger<QuicConnectionAdapter>());
    }
}

#pragma warning restore CA1416
