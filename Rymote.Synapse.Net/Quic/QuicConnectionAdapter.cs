namespace Rymote.Synapse.Net.Quic;

#pragma warning disable CA1416

using System.Net.Quic;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Net.Configuration;
using Rymote.Synapse.Net.Framing;
using Rymote.Synapse.Net.Heartbeat;
using Rymote.Synapse.Networking;

internal sealed partial class QuicConnectionAdapter : IConnection
{
    private readonly QuicConnection _underlying;
    private readonly QuicTransportOptions _options;
    private readonly int _negotiatedMaxFrameSize;
    private readonly QuicStreamAdapter _controlStream;
    private readonly ILogger _logger;
    private readonly Channel<IStream> _acceptedStreams = Channel.CreateUnbounded<IStream>();
    private readonly CancellationTokenSource _lifetime = new();
    private readonly TaskCompletionSource _closedSource = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Task _acceptTask;
    private readonly Task _controlTask;
    private readonly HeartbeatLoop _heartbeat;
    private int _disposed;

    public QuicConnectionAdapter(
        QuicConnection underlying,
        QuicTransportOptions options,
        NodeIdentity remoteIdentity,
        int negotiatedMaxFrameSize,
        QuicStream controlStream,
        ILogger logger)
    {
        _underlying = underlying;
        _options = options;
        RemoteIdentity = remoteIdentity;
        _negotiatedMaxFrameSize = negotiatedMaxFrameSize;
        _logger = logger;
        _controlStream = new QuicStreamAdapter(controlStream, reportedId: 0u, _negotiatedMaxFrameSize);

        _heartbeat = new HeartbeatLoop(
            sendControlFrame: (payload, kind, cancellationToken) =>
                new ValueTask(_controlStream.SendAsync(payload, kind, cancellationToken)),
            onTimeout: async (_, _) =>
            {
                await DisposeInternalAsync();
            },
            keepAliveInterval: options.KeepAliveInterval,
            maxMissedHeartbeats: options.MaxMissedHeartbeats,
            logger: logger);

        _acceptTask = Task.Run(AcceptInboundStreamsAsync);
        _controlTask = Task.Run(ConsumeControlStreamAsync);
    }

    public NodeIdentity RemoteIdentity { get; }

    public async Task<IStream> OpenStreamAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
        QuicStream stream = await _underlying.OpenOutboundStreamAsync(
            QuicStreamType.Bidirectional, cancellationToken);
        return new QuicStreamAdapter(stream, (uint)stream.Id, _negotiatedMaxFrameSize);
    }

    public IAsyncEnumerable<IStream> AcceptStreamsAsync(CancellationToken cancellationToken) =>
        _acceptedStreams.Reader.ReadAllAsync(cancellationToken);

    public Task WaitForClosedAsync(CancellationToken cancellationToken) =>
        _closedSource.Task.WaitAsync(cancellationToken);

    public ValueTask DisposeAsync() => DisposeInternalAsync();

    private async Task AcceptInboundStreamsAsync()
    {
        try
        {
            while (!_lifetime.IsCancellationRequested)
            {
                QuicStream inbound;
                try
                {
                    inbound = await _underlying.AcceptInboundStreamAsync(_lifetime.Token);
                }
                catch (QuicException) { break; }
                catch (OperationCanceledException) { break; }

                QuicStreamAdapter adapter = new(inbound, (uint)inbound.Id, _negotiatedMaxFrameSize);
                _acceptedStreams.Writer.TryWrite(adapter);
            }
        }
        catch (Exception unexpected)
        {
            LogAcceptLoopEnded(_logger, unexpected);
        }
        finally
        {
            _acceptedStreams.Writer.TryComplete();
        }
    }

    private async Task ConsumeControlStreamAsync()
    {
        try
        {
            await foreach (Frame frame in _controlStream.ReceiveAsync(_lifetime.Token))
            {
                switch (frame.Kind)
                {
                    case FrameKind.Ping:
                        await _controlStream.SendAsync(ReadOnlyMemory<byte>.Empty, FrameKind.Pong, _lifetime.Token);
                        break;
                    case FrameKind.Pong:
                        _heartbeat.OnPongReceived();
                        break;
                    case FrameKind.Goodbye:
                        await DisposeInternalAsync();
                        return;
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception unexpected)
        {
            LogControlConsumerEnded(_logger, unexpected);
        }
    }

    private async ValueTask DisposeInternalAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        await _lifetime.CancelAsync();
        await _heartbeat.DisposeAsync();
        await _controlStream.DisposeAsync();
        try { await _underlying.CloseAsync(0).AsTask(); } catch { }
        try { await _underlying.DisposeAsync(); } catch { }
        _acceptedStreams.Writer.TryComplete();
        _closedSource.TrySetResult();
        _lifetime.Dispose();
    }

    [LoggerMessage(EventId = 7201, Level = LogLevel.Debug,
        Message = "QUIC accept loop ended.")]
    private static partial void LogAcceptLoopEnded(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 7202, Level = LogLevel.Debug,
        Message = "QUIC control stream consumer ended.")]
    private static partial void LogControlConsumerEnded(ILogger logger, Exception exception);
}

#pragma warning restore CA1416
