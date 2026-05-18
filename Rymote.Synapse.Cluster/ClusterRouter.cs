using System.Buffers;
using System.Collections.Immutable;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Cluster.Dispatch;
using Rymote.Synapse.Cluster.Internal;
using Rymote.Synapse.Cluster.Peer;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Serialization;

namespace Rymote.Synapse.Cluster;

internal sealed partial class ClusterRouter : IClusterRouter
{
    private readonly ClusterManager _manager;
    private readonly SynapseBusOptions _busOptions;
    private readonly PeerFireAndForgetDispatcher _fireAndForgetDispatcher;
    private readonly PeerSynchronousDispatcher _synchronousDispatcher;
    private readonly PeerAtLeastOnceDispatcherFactory _atLeastOnceDispatcherFactory;
    private readonly IMessageLog? _messageLog;
    private readonly ISerializer? _serializer;
    private readonly ITypeRegistry _typeRegistry;
    private readonly ILogger<ClusterRouter> _logger;

    public ClusterRouter(
        ClusterManager manager,
        SynapseBusOptions busOptions,
        PeerFireAndForgetDispatcher fireAndForgetDispatcher,
        PeerSynchronousDispatcher synchronousDispatcher,
        PeerAtLeastOnceDispatcherFactory atLeastOnceDispatcherFactory,
        IMessageLog? messageLog,
        ISerializer? serializer,
        ITypeRegistry typeRegistry,
        ILogger<ClusterRouter> logger)
    {
        _manager = manager;
        _busOptions = busOptions;
        _fireAndForgetDispatcher = fireAndForgetDispatcher;
        _synchronousDispatcher = synchronousDispatcher;
        _atLeastOnceDispatcherFactory = atLeastOnceDispatcherFactory;
        _messageLog = messageLog;
        _serializer = serializer;
        _typeRegistry = typeRegistry;
        _logger = logger;
    }

    public async Task RouteAsync<TPayload>(
        string typeName,
        Envelope<TPayload> envelope,
        IEventContext context,
        CancellationToken cancellationToken)
    {
        ImmutableHashSet<NodeIdentity> interested = _manager.InterestTable.GetInterested(typeName);
        if (interested.IsEmpty) return;

        ImmutableHashSet<NodeIdentity> targets = envelope.PartitionKey is not null
            ? ImmutableHashSet.Create(PartitionRouter.PickOne(envelope.PartitionKey, interested))
            : interested;

        MessageTypeOptions typeOptions = _busOptions.GetOrAdd(typeof(TPayload));

        bool loggedForAtLeastOnce = false;

        foreach (NodeIdentity targetIdentity in targets)
        {
            if (!_manager.Peers.TryGetValue(targetIdentity, out ClusterPeer? peer)) continue;
            if (peer.IsDead) continue;

            try
            {
                switch (typeOptions.Dispatch)
                {
                    case DispatchPolicy.Synchronous:
                        await _synchronousDispatcher.DispatchAsync(peer, envelope, cancellationToken);
                        break;
                    case DispatchPolicy.FireAndForget:
                        await _fireAndForgetDispatcher.DispatchAsync(peer, envelope, cancellationToken);
                        break;
                    case DispatchPolicy.AtLeastOnce when _messageLog is not null && _serializer is not null:
                        _atLeastOnceDispatcherFactory.EnsureForPeerTopic(peer, typeName);
                        if (!loggedForAtLeastOnce)
                        {
                            await AppendToLogForAtLeastOnceAsync(typeName, envelope, cancellationToken);
                            loggedForAtLeastOnce = true;
                        }
                        break;
                    default:
                        break;
                }
            }
            catch (Exception sendError) when (sendError is not OperationCanceledException)
            {
                LogPeerDispatchFailed(_logger, sendError, peer.RemoteIdentity, typeName);
            }
        }
    }

    private async Task AppendToLogForAtLeastOnceAsync<TPayload>(
        string typeName,
        Envelope<TPayload> envelope,
        CancellationToken cancellationToken)
    {
        ArrayBufferWriter<byte> payloadWriter = new();
        _serializer!.Serialize(envelope.Payload, payloadWriter);

        EnvelopeHeader header = new()
        {
            TypeName = typeName,
            MessageId = envelope.MessageId,
            Timestamp = envelope.Timestamp,
            CorrelationId = envelope.CorrelationId,
            PartitionKey = envelope.PartitionKey,
            TraceParent = envelope.TraceParent,
            TraceState = envelope.TraceState,
            Headers = envelope.Headers,
            DispatchHint = DispatchHint.AtLeastOnce,
            Attempt = 0
        };

        await _messageLog!.AppendAsync(header, payloadWriter.WrittenMemory, cancellationToken);
    }

    [LoggerMessage(EventId = 8501, Level = LogLevel.Warning,
        Message = "Cluster dispatch to peer {RemoteIdentity} for type {TypeName} failed.")]
    private static partial void LogPeerDispatchFailed(
        ILogger logger,
        Exception exception,
        NodeIdentity remoteIdentity,
        string typeName);
}
