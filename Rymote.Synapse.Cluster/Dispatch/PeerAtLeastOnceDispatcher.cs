using System.Buffers;
using MessagePack;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Cluster.Peer;
using Rymote.Synapse.Cluster.Wire;
using Rymote.Synapse.Networking;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Serialization;

namespace Rymote.Synapse.Cluster.Dispatch;

internal sealed partial class PeerAtLeastOnceDispatcher : IAsyncDisposable
{
    private readonly ClusterPeer _peer;
    private readonly string _typeName;
    private readonly SubscriptionId _virtualSubscriptionId;
    private readonly IMessageLog _log;
    private readonly ITrackedMessageLog? _trackedLog;
    private readonly IEnvelopeCodec _envelopeCodec;
    private readonly ILogger<PeerAtLeastOnceDispatcher> _logger;
    private readonly TimeSpan _ackTimeout;
    private readonly CancellationTokenSource _stopSource = new();
    private readonly Task _readerTask;
    private LogPosition _cursor;
    private int _disposed;

    public PeerAtLeastOnceDispatcher(
        ClusterPeer peer,
        string typeName,
        IMessageLog log,
        IEnvelopeCodec envelopeCodec,
        TimeSpan ackTimeout,
        ILogger<PeerAtLeastOnceDispatcher> logger)
    {
        _peer = peer;
        _typeName = typeName;
        _virtualSubscriptionId = SubscriptionId.FromPeerTopic(peer.RemoteIdentity, typeName);
        _log = log;
        _trackedLog = log as ITrackedMessageLog;
        _envelopeCodec = envelopeCodec;
        _ackTimeout = ackTimeout;
        _logger = logger;

        _cursor = _trackedLog?.TrackSubscription(_virtualSubscriptionId) ?? new LogPosition(0);
        _readerTask = Task.Run(ReadLoopAsync, _stopSource.Token);
    }

    public SubscriptionId VirtualSubscriptionId => _virtualSubscriptionId;
    public LogPosition Cursor => _cursor;

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;

        await _stopSource.CancelAsync();
        try { await _readerTask; } catch (OperationCanceledException) { }
        _trackedLog?.UntrackSubscription(_virtualSubscriptionId);
        _stopSource.Dispose();
    }

    private async Task ReadLoopAsync()
    {
        try
        {
            await foreach (LoggedEnvelope logged in _log.ReadFromAsync(_cursor, _stopSource.Token))
            {
                if (_stopSource.Token.IsCancellationRequested) break;
                if (logged.Header.TypeName != _typeName) continue;

                while (!_stopSource.Token.IsCancellationRequested && _peer.Connection is null)
                {
                    await Task.Delay(100, _stopSource.Token);
                }
                if (_stopSource.Token.IsCancellationRequested) break;

                try
                {
                    ArrayBufferWriter<byte> envelopeWriter = new();
                    _envelopeCodec.WriteEnvelope(logged.Header, logged.Payload.Span, envelopeWriter);

                    if (_peer.Connection is null) continue;

                    using CancellationTokenSource ackCts =
                        CancellationTokenSource.CreateLinkedTokenSource(_stopSource.Token);
                    ackCts.CancelAfter(_ackTimeout);

                    await using IStream stream = await _peer.Connection.OpenStreamAsync(ackCts.Token);
                    await stream.SendAsync(envelopeWriter.WrittenMemory, FrameKind.Data, ackCts.Token);

                    ClusterDispatchOutcome outcome = await ReceiveAckAsync(stream, ackCts.Token);
                    if (outcome == ClusterDispatchOutcome.Handled || outcome == ClusterDispatchOutcome.Dropped)
                    {
                        await _log.AcknowledgeAsync(_virtualSubscriptionId, logged.Position, _stopSource.Token);
                        _cursor = logged.Position;
                    }
                }
                catch (OperationCanceledException) when (_stopSource.IsCancellationRequested) { break; }
                catch (Exception sendError)
                {
                    LogSendFailed(_logger, sendError, _peer.RemoteIdentity, logged.Header.MessageId);
                    await Task.Delay(TimeSpan.FromMilliseconds(200), _stopSource.Token);
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception unexpected)
        {
            LogReaderLoopFailed(_logger, unexpected, _peer.RemoteIdentity);
        }
    }

    private static async Task<ClusterDispatchOutcome> ReceiveAckAsync(IStream stream, CancellationToken cancellationToken)
    {
        await foreach (Frame frame in stream.ReceiveAsync(cancellationToken))
        {
            if (frame.Kind == FrameKind.Ack && frame.Payload.Length >= 1)
            {
                ClusterAck ack = MessagePackSerializer.Deserialize<ClusterAck>(
                    frame.Payload, cancellationToken: CancellationToken.None);
                return (ClusterDispatchOutcome)ack.Outcome;
            }
        }
        return ClusterDispatchOutcome.Handled;
    }

    [LoggerMessage(EventId = 8301, Level = LogLevel.Debug,
        Message = "AtLeastOnce send to peer {RemoteIdentity} failed for message {MessageId}.")]
    private static partial void LogSendFailed(ILogger logger, Exception exception, NodeIdentity remoteIdentity, Guid messageId);

    [LoggerMessage(EventId = 8302, Level = LogLevel.Error,
        Message = "AtLeastOnce reader loop for peer {RemoteIdentity} terminated unexpectedly.")]
    private static partial void LogReaderLoopFailed(ILogger logger, Exception exception, NodeIdentity remoteIdentity);
}
