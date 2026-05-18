using Microsoft.Extensions.Logging;
using Rymote.Synapse.Diagnostics;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Internal;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Serialization;

namespace Rymote.Synapse.Cluster.Internal;

internal sealed partial class DeadPeerDrainer
{
    private readonly IMessageLog _messageLog;
    private readonly ITrackedMessageLog? _trackedMessageLog;
    private readonly DeadLetterRouter _deadLetterRouter;
    private readonly ISerializer _serializer;
    private readonly SynapseBusOptions _busOptions;
    private readonly ITypeRegistry _typeRegistry;
    private readonly ILogger<DeadPeerDrainer> _logger;

    public DeadPeerDrainer(
        IMessageLog messageLog,
        DeadLetterRouter deadLetterRouter,
        ISerializer serializer,
        SynapseBusOptions busOptions,
        ITypeRegistry typeRegistry,
        ILogger<DeadPeerDrainer> logger)
    {
        _messageLog = messageLog ?? throw new ArgumentNullException(nameof(messageLog));
        _trackedMessageLog = messageLog as ITrackedMessageLog;
        _deadLetterRouter = deadLetterRouter ?? throw new ArgumentNullException(nameof(deadLetterRouter));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _busOptions = busOptions ?? throw new ArgumentNullException(nameof(busOptions));
        _typeRegistry = typeRegistry ?? throw new ArgumentNullException(nameof(typeRegistry));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public async Task DrainAsync(
        NodeIdentity peerIdentity,
        string typeName,
        LogPosition currentCursor,
        CancellationToken cancellationToken)
    {
        Type runtimeType;
        try
        {
            runtimeType = _typeRegistry.ResolveType(typeName);
        }
        catch (KeyNotFoundException)
        {
            LogUnknownTypeSkipped(_logger, typeName, peerIdentity);
            return;
        }

        MessageTypeOptions typeOptions = _busOptions.GetOrAdd(runtimeType);
        if (typeOptions.Dispatch is not DispatchPolicy.AtLeastOnce atLeastOncePolicy)
        {
            return;
        }

        DeadLetterDestination deadLetterDestination = atLeastOncePolicy.DeadLetter;

        SubscriptionId drainSubscriptionId = SubscriptionId.NewIdentity();
        LogPosition tailAtDrainTime;

        if (_trackedMessageLog is not null)
        {
            tailAtDrainTime = _trackedMessageLog.TrackSubscription(drainSubscriptionId);
        }
        else
        {
            tailAtDrainTime = new LogPosition(ulong.MaxValue);
        }

        int drainedCount = 0;

        using CancellationTokenSource drainCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        try
        {
            await foreach (LoggedEnvelope logged in _messageLog.ReadFromAsync(currentCursor, drainCts.Token))
            {
                if (logged.Position.Value > tailAtDrainTime.Value)
                {
                    break;
                }

                if (logged.Header.TypeName != typeName) continue;

                try
                {
                    object payload = EnvelopeReconstructor.Deserialize(runtimeType, _serializer, logged.Payload);
                    object envelope = EnvelopeReconstructor.BuildEnvelope(runtimeType, payload, logged.Header);

                    PublishContext context = new()
                    {
                        TypeName = typeName,
                        MessageId = logged.Header.MessageId,
                        Attempt = 1,
                        Headers = logged.Header.Headers,
                        SourceNode = null
                    };

                    await _deadLetterRouter.RouteAsync(deadLetterDestination, envelope, context, cancellationToken);

                    SynapseInstrumentation.DeadLetteredCount.Add(
                        1,
                        new KeyValuePair<string, object?>(SynapseInstrumentationConstants.PeerIdentityTag, peerIdentity.Value),
                        new KeyValuePair<string, object?>(SynapseInstrumentationConstants.TypeNameTag, typeName));

                    drainedCount++;
                }
                catch (OperationCanceledException) { throw; }
#pragma warning disable CA1031
                catch (Exception drainError)
                {
                    LogDrainEnvelopeFailed(_logger, drainError, logged.Header.MessageId, peerIdentity);
                }
#pragma warning restore CA1031

                if (logged.Position.Value >= tailAtDrainTime.Value)
                {
                    break;
                }
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
        }
        catch (OperationCanceledException)
        {
            LogDrainCancelled(_logger, peerIdentity, typeName, drainedCount);
        }
#pragma warning disable CA1031
        catch (Exception unexpected)
        {
            LogDrainFailed(_logger, unexpected, peerIdentity, typeName);
        }
#pragma warning restore CA1031
        finally
        {
            _trackedMessageLog?.UntrackSubscription(drainSubscriptionId);
        }

        if (drainedCount > 0)
        {
            LogDrainCompleted(_logger, peerIdentity, typeName, drainedCount);
        }
    }

    [LoggerMessage(EventId = 8601, Level = LogLevel.Warning,
        Message = "Skipping DLQ drain for unknown type '{TypeName}' for dead peer {PeerIdentity}.")]
    private static partial void LogUnknownTypeSkipped(ILogger logger, string typeName, NodeIdentity peerIdentity);

    [LoggerMessage(EventId = 8602, Level = LogLevel.Warning,
        Message = "Failed to dead-letter envelope {MessageId} during drain for dead peer {PeerIdentity}.")]
    private static partial void LogDrainEnvelopeFailed(ILogger logger, Exception exception, Guid messageId, NodeIdentity peerIdentity);

    [LoggerMessage(EventId = 8603, Level = LogLevel.Debug,
        Message = "DLQ drain cancelled for dead peer {PeerIdentity} type '{TypeName}' after {DrainedCount} records.")]
    private static partial void LogDrainCancelled(ILogger logger, NodeIdentity peerIdentity, string typeName, int drainedCount);

    [LoggerMessage(EventId = 8604, Level = LogLevel.Error,
        Message = "DLQ drain for dead peer {PeerIdentity} type '{TypeName}' failed unexpectedly.")]
    private static partial void LogDrainFailed(ILogger logger, Exception exception, NodeIdentity peerIdentity, string typeName);

    [LoggerMessage(EventId = 8605, Level = LogLevel.Information,
        Message = "Drained {DrainedCount} pending envelopes to DLR for dead peer {PeerIdentity} type '{TypeName}'.")]
    private static partial void LogDrainCompleted(ILogger logger, NodeIdentity peerIdentity, string typeName, int drainedCount);
}
