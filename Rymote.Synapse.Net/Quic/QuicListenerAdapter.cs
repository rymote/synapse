namespace Rymote.Synapse.Net.Quic;

#pragma warning disable CA1416

using System.Buffers;
using System.Net.Quic;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Net.Configuration;
using Rymote.Synapse.Net.Framing;
using Rymote.Synapse.Net.Handshake;
using Rymote.Synapse.Networking;

internal sealed partial class QuicListenerAdapter : IListener
{
    private readonly QuicListener _underlying;
    private readonly QuicTransportOptions _options;
    private readonly NodeIdentity _localIdentity;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ILogger _logger;
    private int _disposed;

    public QuicListenerAdapter(
        QuicListener underlying,
        QuicTransportOptions options,
        NodeIdentity localIdentity,
        ILoggerFactory loggerFactory)
    {
        _underlying = underlying;
        _options = options;
        _localIdentity = localIdentity;
        _loggerFactory = loggerFactory;
        _logger = loggerFactory.CreateLogger<QuicListenerAdapter>();
    }

    public async IAsyncEnumerable<IConnection> AcceptAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            QuicConnection connection;
            try
            {
                connection = await _underlying.AcceptConnectionAsync(cancellationToken);
            }
            catch (OperationCanceledException) { yield break; }
            catch (QuicException) { yield break; }

            IConnection? wrapped = await TryHandshakeAsync(connection, cancellationToken);
            if (wrapped is not null)
            {
                yield return wrapped;
            }
        }
    }

    private async Task<IConnection?> TryHandshakeAsync(QuicConnection connection, CancellationToken cancellationToken)
    {
        try
        {
            QuicStream controlStream = await connection.AcceptInboundStreamAsync(cancellationToken);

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
        catch (Exception failure)
        {
            LogHandshakeFailed(_logger, failure);
            try { await connection.DisposeAsync(); } catch { }
            return null;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }
        try { await _underlying.DisposeAsync(); } catch { }
    }

    [LoggerMessage(EventId = 7301, Level = LogLevel.Warning,
        Message = "QUIC listener: handshake failed.")]
    private static partial void LogHandshakeFailed(ILogger logger, Exception exception);
}

#pragma warning restore CA1416
