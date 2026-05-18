namespace Rymote.Synapse.Dispatch;

using Microsoft.Extensions.Logging;
using Rymote.Synapse.Failure;
using Rymote.Synapse.Internal;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Serialization;

public sealed class DispatcherFactory
{
    private readonly HandlerInvoker _invoker;
    private readonly ILoggerFactory _loggerFactory;
    private readonly IMessageLog? _messageLog;
    private readonly ISerializer? _serializer;
    private readonly ITypeRegistry _typeRegistry;
    private readonly SynapseBusOptions _options;

    public DispatcherFactory(
        HandlerInvoker invoker,
        ILoggerFactory loggerFactory,
        SynapseBusOptions options,
        ITypeRegistry typeRegistry,
        IMessageLog? messageLog = null,
        ISerializer? serializer = null)
    {
        _invoker = invoker ?? throw new ArgumentNullException(nameof(invoker));
        _loggerFactory = loggerFactory ?? throw new ArgumentNullException(nameof(loggerFactory));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _typeRegistry = typeRegistry ?? throw new ArgumentNullException(nameof(typeRegistry));
        _messageLog = messageLog;
        _serializer = serializer;
    }

    public ISubscriptionDispatcher Create(
        SubscriptionId identifier,
        Type payloadType,
        DispatchPolicy policy,
        Func<object, IEventContext, CancellationToken, Task> handler,
        IFailurePolicy? subscriptionFailurePolicy,
        DeadLetterSink? deadLetterSink)
    {
        ArgumentNullException.ThrowIfNull(payloadType);
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentNullException.ThrowIfNull(handler);

        IFailurePolicy effectiveFailurePolicy =
            subscriptionFailurePolicy ?? DefaultFailurePolicyFor(policy);

        return policy switch
        {
            DispatchPolicy.Synchronous => new SynchronousDispatcher(
                identifier, handler, effectiveFailurePolicy, _invoker, deadLetterSink),

            DispatchPolicy.FireAndForget fireAndForget => new FireAndForgetDispatcher(
                identifier, handler, fireAndForget,
                effectiveFailurePolicy, _invoker,
                _loggerFactory.CreateLogger<FireAndForgetDispatcher>(),
                deadLetterSink),

            DispatchPolicy.AtLeastOnce atLeastOnce => CreateAtLeastOnceDispatcher(
                identifier, payloadType, handler, atLeastOnce,
                effectiveFailurePolicy, deadLetterSink),

            _ => throw new NotSupportedException($"Unsupported dispatch policy: {policy.GetType()}.")
        };
    }

    private AtLeastOnceDispatcher CreateAtLeastOnceDispatcher(
        SubscriptionId identifier,
        Type payloadType,
        Func<object, IEventContext, CancellationToken, Task> handler,
        DispatchPolicy.AtLeastOnce policy,
        IFailurePolicy failurePolicy,
        DeadLetterSink? deadLetterSink)
    {
        if (_messageLog is null)
        {
            throw new InvalidOperationException(
                "AtLeastOnce dispatch requires an IMessageLog. " +
                "Add a persistence provider via `.UseMemoryPersistence()` (or another) on the builder.");
        }

        if (_serializer is null)
        {
            throw new InvalidOperationException(
                "AtLeastOnce dispatch requires an ISerializer. " +
                "Register one via `.UseMessagePackSerialization()` (or another) on the builder.");
        }

        return new AtLeastOnceDispatcher(
            identifier,
            payloadType,
            handler,
            policy,
            failurePolicy,
            _invoker,
            _messageLog,
            _typeRegistry,
            _serializer,
            _options.NodeIdentity,
            deadLetterSink,
            _loggerFactory.CreateLogger<AtLeastOnceDispatcher>());
    }

    private static IFailurePolicy DefaultFailurePolicyFor(DispatchPolicy policy) => policy switch
    {
        DispatchPolicy.Synchronous => FailurePolicy.Rethrow,
        DispatchPolicy.FireAndForget => FailurePolicy
            .Retry(maxAttempts: 3, BackoffPolicy.Exponential(
                initial: TimeSpan.FromMilliseconds(100),
                maximum: TimeSpan.FromSeconds(5)))
            .ThenDrop(),
        DispatchPolicy.AtLeastOnce atLeastOnce => FailurePolicy
            .Retry(atLeastOnce.MaxAttempts, atLeastOnce.Backoff)
            .ThenDeadLetter(atLeastOnce.DeadLetter),
        _ => FailurePolicy.Rethrow
    };
}
