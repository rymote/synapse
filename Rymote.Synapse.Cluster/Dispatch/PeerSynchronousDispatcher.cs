using System.Buffers;
using System.Collections.Concurrent;
using MessagePack;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Cluster.Peer;
using Rymote.Synapse.Cluster.Wire;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Networking;
using Rymote.Synapse.Serialization;

namespace Rymote.Synapse.Cluster.Dispatch;

internal sealed class PeerSynchronousDispatcher
{
    private readonly IEnvelopeCodec _envelopeCodec;
    private readonly ISerializer _serializer;
    private readonly ITypeRegistry _typeRegistry;
    private readonly ConcurrentDictionary<Guid, TaskCompletionSource<ClusterDispatchOutcome>> _pendingAcks = new();
    private readonly ILogger<PeerSynchronousDispatcher> _logger;
    private readonly TimeSpan _ackTimeout;

    public PeerSynchronousDispatcher(
        IEnvelopeCodec envelopeCodec,
        ISerializer serializer,
        ITypeRegistry typeRegistry,
        TimeSpan ackTimeout,
        ILogger<PeerSynchronousDispatcher> logger)
    {
        _envelopeCodec = envelopeCodec;
        _serializer = serializer;
        _typeRegistry = typeRegistry;
        _ackTimeout = ackTimeout;
        _logger = logger;
    }

    public async Task DispatchAsync<TPayload>(
        ClusterPeer peer,
        Envelope<TPayload> envelope,
        CancellationToken cancellationToken)
    {
        if (peer.Connection is null) throw new InvalidOperationException("Peer connection is not available.");

        TaskCompletionSource<ClusterDispatchOutcome> ackTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!_pendingAcks.TryAdd(envelope.MessageId, ackTcs))
        {
            throw new InvalidOperationException($"Duplicate MessageId {envelope.MessageId} for synchronous dispatch.");
        }

        try
        {
            ArrayBufferWriter<byte> payloadWriter = new();
            _serializer.Serialize(envelope.Payload, payloadWriter);

            EnvelopeHeader header = new()
            {
                TypeName = _typeRegistry.GetTypeName(typeof(TPayload)),
                MessageId = envelope.MessageId,
                Timestamp = envelope.Timestamp,
                CorrelationId = envelope.CorrelationId,
                PartitionKey = envelope.PartitionKey,
                TraceParent = envelope.TraceParent,
                TraceState = envelope.TraceState,
                Headers = envelope.Headers,
                DispatchHint = DispatchHint.Synchronous,
                Attempt = 0
            };

            ArrayBufferWriter<byte> envelopeWriter = new();
            _envelopeCodec.WriteEnvelope(header, payloadWriter.WrittenMemory.Span, envelopeWriter);

            await using IStream stream = await peer.Connection.OpenStreamAsync(cancellationToken);
            await stream.SendAsync(envelopeWriter.WrittenMemory, FrameKind.Data, cancellationToken);

            using CancellationTokenSource timeoutCts =
                CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(_ackTimeout);

            await foreach (Frame responseFrame in stream.ReceiveAsync(timeoutCts.Token))
            {
                if (responseFrame.Kind == FrameKind.Ack && responseFrame.Payload.Length >= 1)
                {
                    ClusterAck ack = MessagePackSerializer.Deserialize<ClusterAck>(
                        responseFrame.Payload, cancellationToken: CancellationToken.None);
                    ackTcs.TrySetResult((ClusterDispatchOutcome)ack.Outcome);
                }
                break;
            }

            await ackTcs.Task.WaitAsync(timeoutCts.Token);
        }
        finally
        {
            _pendingAcks.TryRemove(envelope.MessageId, out _);
        }
    }

    public void OnAckReceived(ClusterAck ack)
    {
        Guid messageId = new(ack.MessageId);
        if (_pendingAcks.TryGetValue(messageId, out TaskCompletionSource<ClusterDispatchOutcome>? tcs))
        {
            tcs.TrySetResult((ClusterDispatchOutcome)ack.Outcome);
        }
    }
}
