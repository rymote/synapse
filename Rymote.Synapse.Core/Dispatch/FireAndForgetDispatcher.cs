namespace Rymote.Synapse.Dispatch;

using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Diagnostics;
using Rymote.Synapse.Failure;
using Rymote.Synapse.Internal;

public sealed partial class FireAndForgetDispatcher : ISubscriptionDispatcher
{
    private readonly SubscriptionId _identifier;
    private readonly Func<object, IEventContext, CancellationToken, Task> _boxedHandler;
    private readonly DispatchPolicy.FireAndForget _policy;
    private readonly IFailurePolicy _failurePolicy;
    private readonly HandlerInvoker _invoker;
    private readonly ILogger<FireAndForgetDispatcher> _logger;
    private readonly DeadLetterSink? _deadLetterSink;
    private readonly Channel<QueuedItem> _channel;
    private readonly Task _readerTask;
    private readonly CancellationTokenSource _stopSource = new();

    public FireAndForgetDispatcher(
        SubscriptionId identifier,
        Func<object, IEventContext, CancellationToken, Task> handler,
        DispatchPolicy.FireAndForget policy,
        IFailurePolicy failurePolicy,
        HandlerInvoker invoker,
        ILogger<FireAndForgetDispatcher> logger,
        DeadLetterSink? deadLetterSink)
    {
        _identifier = identifier;
        _boxedHandler = handler ?? throw new ArgumentNullException(nameof(handler));
        _policy = policy ?? throw new ArgumentNullException(nameof(policy));
        _failurePolicy = failurePolicy ?? throw new ArgumentNullException(nameof(failurePolicy));
        _invoker = invoker ?? throw new ArgumentNullException(nameof(invoker));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _deadLetterSink = deadLetterSink;

        _channel = Channel.CreateBounded<QueuedItem>(new BoundedChannelOptions(policy.Capacity)
        {
            FullMode = policy.FullMode,
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = false
        });

        _readerTask = Task.Run(ReadLoopAsync);
    }

    public DispatchPolicy Policy => _policy;

    public async Task DispatchAsync<TPayload>(
        Envelope<TPayload> envelope,
        IEventContext context,
        CancellationToken cancellationToken)
    {
        QueuedItem item = new(envelope!, context);

        switch (_policy.FullMode)
        {
            case BoundedChannelFullMode.Wait:
                await _channel.Writer.WriteAsync(item, cancellationToken);
                break;

            case BoundedChannelFullMode.DropOldest:
            {
                bool wasFull = _channel.Reader.CanCount && _channel.Reader.Count >= _policy.Capacity;
                _ = _channel.Writer.TryWrite(item);
                if (wasFull)
                {
                    SynapseDiagnostics.QueueDrops.Add(1);
                }
                break;
            }

            case BoundedChannelFullMode.DropWrite:
            case BoundedChannelFullMode.DropNewest:
                if (!_channel.Writer.TryWrite(item))
                {
                    SynapseDiagnostics.QueueDrops.Add(1);
                    LogChannelFull(_logger, context.MessageId, context.TypeName);
                }
                break;

            default:
                await _channel.Writer.WriteAsync(item, cancellationToken);
                break;
        }
    }

    public async ValueTask DisposeAsync()
    {
        _channel.Writer.TryComplete();
        await _stopSource.CancelAsync();
        try
        {
            await _readerTask;
        }
        catch (OperationCanceledException) { }
        _stopSource.Dispose();
    }

    private async Task ReadLoopAsync()
    {
        try
        {
            while (await _channel.Reader.WaitToReadAsync(_stopSource.Token))
            {
                while (_channel.Reader.TryRead(out QueuedItem item))
                {
                    QueuedItem capturedItem = item;

                    Envelope<object> activityEnvelope = new()
                    {
                        Payload = capturedItem.Envelope,
                        MessageId = capturedItem.Context.MessageId,
                        Timestamp = DateTimeOffset.UtcNow
                    };

                    await _invoker.InvokeAsync<object>(
                        _identifier,
                        handler: (_, context, token) =>
                            _boxedHandler(capturedItem.Envelope, context, token),
                        activityEnvelope,
                        capturedItem.Context,
                        _failurePolicy,
                        _deadLetterSink,
                        _stopSource.Token);
                }
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception unexpected)
        {
            LogReaderLoopFailed(_logger, unexpected, _identifier);
        }
    }

    [LoggerMessage(
        Level = LogLevel.Debug,
        Message = "Fire-and-forget channel full; dropping message {MessageId} of {TypeName}.")]
    private static partial void LogChannelFull(
        ILogger logger,
        Guid messageId,
        string typeName);

    [LoggerMessage(
        Level = LogLevel.Error,
        Message = "Fire-and-forget reader loop terminated unexpectedly for subscription {SubscriptionId}.")]
    private static partial void LogReaderLoopFailed(
        ILogger logger,
        Exception exception,
        SubscriptionId subscriptionId);

    private readonly record struct QueuedItem(object Envelope, IEventContext Context);
}
