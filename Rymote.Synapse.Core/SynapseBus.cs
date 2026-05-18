namespace Rymote.Synapse;

using System.Collections.Immutable;
using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Cluster;
using Rymote.Synapse.Diagnostics;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Internal;
using Rymote.Synapse.Serialization;
using Rymote.Synapse.Subscriptions;

public sealed partial class SynapseBus : ISynapseBus, IAsyncDisposable
{
    private readonly SynapseBusOptions _options;
    private readonly ITypeRegistry _typeRegistry;
    private readonly SubscriptionRegistry _subscriptionRegistry;
    private readonly DispatcherFactory _dispatcherFactory;
    private readonly DeadLetterSink _deadLetterSink;
    private readonly IClusterRouter _clusterRouter;
    private readonly ILogger<SynapseBus> _logger;
    private int _disposed;

    public SynapseBus(
        SynapseBusOptions options,
        ITypeRegistry typeRegistry,
        SubscriptionRegistry subscriptionRegistry,
        DispatcherFactory dispatcherFactory,
        DeadLetterRouter deadLetterRouter,
        IClusterRouter clusterRouter,
        ILogger<SynapseBus> logger)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _typeRegistry = typeRegistry ?? throw new ArgumentNullException(nameof(typeRegistry));
        _subscriptionRegistry = subscriptionRegistry
            ?? throw new ArgumentNullException(nameof(subscriptionRegistry));
        _dispatcherFactory = dispatcherFactory
            ?? throw new ArgumentNullException(nameof(dispatcherFactory));
        ArgumentNullException.ThrowIfNull(deadLetterRouter);
        _deadLetterSink = deadLetterRouter.RouteAsync;
        _clusterRouter = clusterRouter ?? throw new ArgumentNullException(nameof(clusterRouter));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public async Task PublishAsync<TPayload>(
        TPayload payload,
        PublishOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

        string typeName = _typeRegistry.GetTypeName(typeof(TPayload));

        using Activity? activity = SynapseDiagnostics.ActivitySource.StartActivity(
            SynapseActivityNames.Publish);
        activity?.SetTag(SynapseActivityNames.TagType, typeName);
        activity?.SetTag(SynapseInstrumentationConstants.TypeNameTag, typeName);

        Envelope<TPayload> envelope = EnvelopeFactory.Create(payload, options);
        activity?.SetTag(SynapseActivityNames.TagMessageId, envelope.MessageId);
        if (envelope.PartitionKey is not null)
        {
            activity?.SetTag(SynapseActivityNames.TagPartitionKey, envelope.PartitionKey);
        }

        long startTimestamp = Stopwatch.GetTimestamp();
        SynapseDiagnostics.PublishCount.Add(1);
        SynapseInstrumentation.PublishCount.Add(
            1,
            new KeyValuePair<string, object?>(SynapseInstrumentationConstants.TypeNameTag, typeName));

        try
        {
            ImmutableArray<SubscriptionEntry> entries =
                _subscriptionRegistry.GetEntries(typeof(TPayload));

            PublishContext context = new()
            {
                TypeName = typeName,
                MessageId = envelope.MessageId,
                Attempt = 1,
                Headers = envelope.Headers,
                SourceNode = _options.NodeIdentity
            };

            List<Exception>? errors = null;

            foreach (SubscriptionEntry entry in entries)
            {
                try
                {
                    await entry.Dispatcher.DispatchAsync(envelope, context, cancellationToken);
                }
                catch (Exception exception) when (exception is not OperationCanceledException)
                {
                    if (entry.Policy is DispatchPolicy.Synchronous)
                    {
                        errors ??= [];
                        errors.Add(exception);
                    }
                    else
                    {
                        LogAsyncDispatchUnexpectedThrow(_logger, exception, entry.Identifier);
                    }
                }
            }

            try
            {
                await _clusterRouter.RouteAsync(typeName, envelope, context, cancellationToken);
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                errors ??= [];
                errors.Add(exception);
            }

            if (errors is { Count: > 0 })
            {
                throw new AggregateException(errors);
            }
        }
        finally
        {
            double elapsedMilliseconds = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
            SynapseDiagnostics.PublishLatency.Record(elapsedMilliseconds);
            SynapseInstrumentation.PublishDurationMilliseconds.Record(
                elapsedMilliseconds,
                new KeyValuePair<string, object?>(SynapseInstrumentationConstants.TypeNameTag, typeName));
        }
    }

    public Subscription Subscribe<TPayload>(
        Func<Envelope<TPayload>, IEventContext, CancellationToken, Task> handler)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

        ArgumentNullException.ThrowIfNull(handler);

        SubscriptionId identifier = SubscriptionId.NewIdentity();
        MessageTypeOptions typeOptions = _options.GetOrAdd(typeof(TPayload));

        Func<object, IEventContext, CancellationToken, Task> boxedHandler =
            (envelopeAsObject, context, cancellationToken) =>
                handler((Envelope<TPayload>)envelopeAsObject, context, cancellationToken);

        ISubscriptionDispatcher dispatcher = _dispatcherFactory.Create(
            identifier,
            payloadType: typeof(TPayload),
            policy: typeOptions.Dispatch,
            handler: boxedHandler,
            subscriptionFailurePolicy: typeOptions.FailurePolicy,
            deadLetterSink: _deadLetterSink);

        SubscriptionEntry entry = new()
        {
            Identifier = identifier,
            Policy = typeOptions.Dispatch,
            Dispatcher = dispatcher,
            FailurePolicy = typeOptions.FailurePolicy
        };

        _subscriptionRegistry.Register(typeof(TPayload), entry);

        Subscription subscription = new(
            identifier,
            async () =>
            {
                _subscriptionRegistry.Remove(typeof(TPayload), entry);
                await dispatcher.DisposeAsync();
            });

        if (typeOptions.FailurePolicy is not null)
        {
            subscription.OnFailure(typeOptions.FailurePolicy);
        }

        return subscription;
    }

    internal async Task DispatchInboundAsync<TPayload>(
        Envelope<TPayload> envelope,
        NodeIdentity sourceNode,
        CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _disposed) == 1)
        {
            return;
        }

        string typeName = _typeRegistry.GetTypeName(typeof(TPayload));

        ImmutableArray<SubscriptionEntry> entries =
            _subscriptionRegistry.GetEntries(typeof(TPayload));
        if (entries.IsDefaultOrEmpty)
        {
            return;
        }

        PublishContext context = new()
        {
            TypeName = typeName,
            MessageId = envelope.MessageId,
            Attempt = 1,
            Headers = envelope.Headers,
            SourceNode = sourceNode
        };

        foreach (SubscriptionEntry entry in entries)
        {
            try
            {
                await entry.Dispatcher.DispatchAsync(envelope, context, cancellationToken);
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                if (entry.Policy is DispatchPolicy.Synchronous)
                {
                    throw;
                }
                else
                {
                    LogInboundDispatchUnexpectedThrow(_logger, exception, entry.Identifier, sourceNode);
                }
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        IReadOnlyCollection<SubscriptionEntry> entries = _subscriptionRegistry.SnapshotAll();
        _subscriptionRegistry.Clear();

        foreach (SubscriptionEntry entry in entries)
        {
            try
            {
                await entry.Dispatcher.DisposeAsync();
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                LogDisposeFailure(_logger, exception, entry.Identifier);
            }
        }
    }

    [LoggerMessage(
        Level = LogLevel.Error,
        Message = "Async dispatch unexpectedly threw for subscription {SubscriptionId}.")]
    private static partial void LogAsyncDispatchUnexpectedThrow(
        ILogger logger,
        Exception exception,
        SubscriptionId subscriptionId);

    [LoggerMessage(
        Level = LogLevel.Error,
        Message = "Failed to dispose subscription {SubscriptionId} during bus shutdown.")]
    private static partial void LogDisposeFailure(
        ILogger logger,
        Exception exception,
        SubscriptionId subscriptionId);

    [LoggerMessage(
        Level = LogLevel.Error,
        Message = "Inbound dispatch unexpectedly threw for subscription {SubscriptionId} from peer {SourceNode}.")]
    private static partial void LogInboundDispatchUnexpectedThrow(
        ILogger logger,
        Exception exception,
        SubscriptionId subscriptionId,
        NodeIdentity sourceNode);
}
