namespace Rymote.Synapse.Dispatch;

using System.Buffers;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Failure;
using Rymote.Synapse.Internal;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Serialization;

internal sealed partial class AtLeastOnceDispatcher : ISubscriptionDispatcher
{
    private readonly SubscriptionId _identifier;
    private readonly Type _payloadType;
    private readonly Func<object, IEventContext, CancellationToken, Task> _boxedHandler;
    private readonly DispatchPolicy.AtLeastOnce _policy;
    private readonly IFailurePolicy _failurePolicy;
    private readonly HandlerInvoker _invoker;
    private readonly IMessageLog _log;
    private readonly ITrackedMessageLog? _trackedLog;
    private readonly ITypeRegistry _typeRegistry;
    private readonly ISerializer _serializer;
    private readonly NodeIdentity _selfNode;
    private readonly DeadLetterSink? _deadLetterSink;
    private readonly ILogger<AtLeastOnceDispatcher> _logger;
    private readonly CancellationTokenSource _stopSource = new();
    private readonly Task _readerTask;
    private LogPosition _cursor;

    public AtLeastOnceDispatcher(
        SubscriptionId identifier,
        Type payloadType,
        Func<object, IEventContext, CancellationToken, Task> boxedHandler,
        DispatchPolicy.AtLeastOnce policy,
        IFailurePolicy failurePolicy,
        HandlerInvoker invoker,
        IMessageLog log,
        ITypeRegistry typeRegistry,
        ISerializer serializer,
        NodeIdentity selfNode,
        DeadLetterSink? deadLetterSink,
        ILogger<AtLeastOnceDispatcher> logger)
    {
        _identifier = identifier;
        _payloadType = payloadType ?? throw new ArgumentNullException(nameof(payloadType));
        _boxedHandler = boxedHandler ?? throw new ArgumentNullException(nameof(boxedHandler));
        _policy = policy ?? throw new ArgumentNullException(nameof(policy));
        _failurePolicy = failurePolicy ?? throw new ArgumentNullException(nameof(failurePolicy));
        _invoker = invoker ?? throw new ArgumentNullException(nameof(invoker));
        _log = log ?? throw new ArgumentNullException(nameof(log));
        _typeRegistry = typeRegistry ?? throw new ArgumentNullException(nameof(typeRegistry));
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _selfNode = selfNode;
        _deadLetterSink = deadLetterSink;
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));

        _trackedLog = log as ITrackedMessageLog;
        _cursor = _trackedLog?.TrackSubscription(_identifier) ?? new LogPosition(0);
        _readerTask = Task.Run(ReadLoopAsync);
    }

    public DispatchPolicy Policy => _policy;

    public async Task DispatchAsync<TPayload>(
        Envelope<TPayload> envelope,
        IEventContext context,
        CancellationToken cancellationToken)
    {
        ArrayBufferWriter<byte> writer = new();
        _serializer.Serialize(envelope.Payload, writer);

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
            DispatchHint = DispatchHint.AtLeastOnce,
            Attempt = 0
        };

        await _log.AppendAsync(header, writer.WrittenMemory, cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        await _stopSource.CancelAsync();
        try
        {
            await _readerTask;
        }
        catch (OperationCanceledException) { }

        _trackedLog?.UntrackSubscription(_identifier);
        _stopSource.Dispose();
    }

    private async Task ReadLoopAsync()
    {
        try
        {
            await foreach (LoggedEnvelope logged in _log.ReadFromAsync(_cursor, _stopSource.Token))
            {
                if (_stopSource.Token.IsCancellationRequested) break;

                Type runtimeType;
                try
                {
                    runtimeType = _typeRegistry.ResolveType(logged.Header.TypeName);
                }
                catch (KeyNotFoundException keyMissing)
                {
                    LogUnknownTypeName(_logger, keyMissing, logged.Header.TypeName, logged.Header.MessageId);
                    await _log.AcknowledgeAsync(_identifier, logged.Position, _stopSource.Token);
                    _cursor = logged.Position;
                    continue;
                }

                object payload = EnvelopeReconstructor.Deserialize(runtimeType, _serializer, logged.Payload);
                object envelope = EnvelopeReconstructor.BuildEnvelope(runtimeType, payload, logged.Header);

                PublishContext context = new()
                {
                    TypeName = logged.Header.TypeName,
                    MessageId = logged.Header.MessageId,
                    Attempt = 1,
                    Headers = logged.Header.Headers,
                    SourceNode = _selfNode
                };

                try
                {
                    object capturedEnvelope = envelope;
                    await _invoker.InvokeAsync<object>(
                        _identifier,
                        handler: (_, eventContext, token) =>
                            _boxedHandler(capturedEnvelope, eventContext, token),
                        envelope: new Envelope<object>
                        {
                            Payload = capturedEnvelope,
                            MessageId = logged.Header.MessageId,
                            Timestamp = logged.Header.Timestamp
                        },
                        context,
                        _failurePolicy,
                        _deadLetterSink,
                        _stopSource.Token);

                    await _log.AcknowledgeAsync(_identifier, logged.Position, _stopSource.Token);
                    _cursor = logged.Position;
                }
                catch (OperationCanceledException) { break; }
                catch (Exception unexpected) when (!_stopSource.IsCancellationRequested)
                {
                    // HandlerInvoker only rethrows when the failure policy is Rethrow.
                    // Contract: do NOT advance the cursor so the next iteration retries the same message.
                    LogHandlerRethrow(_logger, unexpected, _identifier, logged.Position.Value);
                    await Task.Delay(TimeSpan.FromMilliseconds(50), _stopSource.Token);
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (ObjectDisposedException) { }
        catch (Exception unexpected)
        {
            LogReaderLoopFailure(_logger, unexpected, _identifier);
        }
    }

    [LoggerMessage(EventId = 5001, Level = LogLevel.Warning,
        Message = "Unknown type name {TypeName} in message {MessageId}; cursor advanced past it.")]
    private static partial void LogUnknownTypeName(
        ILogger logger, Exception exception, string typeName, Guid messageId);

    [LoggerMessage(EventId = 5002, Level = LogLevel.Warning,
        Message = "AtLeastOnce subscription {SubscriptionId} handler rethrew at position {Position}; will retry.")]
    private static partial void LogHandlerRethrow(
        ILogger logger, Exception exception, SubscriptionId subscriptionId, ulong position);

    [LoggerMessage(EventId = 5003, Level = LogLevel.Error,
        Message = "AtLeastOnce reader loop terminated unexpectedly for subscription {SubscriptionId}.")]
    private static partial void LogReaderLoopFailure(
        ILogger logger, Exception exception, SubscriptionId subscriptionId);
}
