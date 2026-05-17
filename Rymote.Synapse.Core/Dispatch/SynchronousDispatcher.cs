namespace Rymote.Synapse.Dispatch;

using Rymote.Synapse.Failure;
using Rymote.Synapse.Internal;

public sealed class SynchronousDispatcher : ISubscriptionDispatcher
{
    private readonly SubscriptionId _identifier;
    private readonly Func<object, IEventContext, CancellationToken, Task> _boxedHandler;
    private readonly IFailurePolicy _failurePolicy;
    private readonly HandlerInvoker _invoker;
    private readonly DeadLetterSink? _deadLetterSink;

    public SynchronousDispatcher(
        SubscriptionId identifier,
        Func<object, IEventContext, CancellationToken, Task> handler,
        IFailurePolicy failurePolicy,
        HandlerInvoker invoker,
        DeadLetterSink? deadLetterSink)
    {
        _identifier = identifier;
        _boxedHandler = handler ?? throw new ArgumentNullException(nameof(handler));
        _failurePolicy = failurePolicy ?? throw new ArgumentNullException(nameof(failurePolicy));
        _invoker = invoker ?? throw new ArgumentNullException(nameof(invoker));
        _deadLetterSink = deadLetterSink;
    }

    public DispatchPolicy Policy { get; } = new DispatchPolicy.Synchronous();

    public Task DispatchAsync<TPayload>(
        Envelope<TPayload> envelope,
        IEventContext context,
        CancellationToken cancellationToken)
    {
        return _invoker.InvokeAsync<TPayload>(
            _identifier,
            handler: (typedEnvelope, typedContext, token) =>
                _boxedHandler(typedEnvelope!, typedContext, token),
            envelope,
            context,
            _failurePolicy,
            _deadLetterSink,
            cancellationToken);
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
