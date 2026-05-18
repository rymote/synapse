namespace Rymote.Synapse.Internal;

using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Diagnostics;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Failure;

public sealed partial class HandlerInvoker(ILogger<HandlerInvoker> logger)
{
    public async Task InvokeAsync<TPayload>(
        SubscriptionId subscriptionId,
        Func<Envelope<TPayload>, IEventContext, CancellationToken, Task> handler,
        Envelope<TPayload> envelope,
        IEventContext context,
        IFailurePolicy failurePolicy,
        DeadLetterSink? deadLetterSink,
        CancellationToken cancellationToken)
    {
        int attempt = 1;

        while (true)
        {
            using Activity? activity = SynapseDiagnostics.ActivitySource.StartActivity(
                SynapseActivityNames.Dispatch);
            activity?.SetTag(SynapseActivityNames.TagType, context.TypeName);
            activity?.SetTag(SynapseActivityNames.TagMessageId, context.MessageId);
            activity?.SetTag(SynapseActivityNames.TagSubscriptionId, subscriptionId.ToString());
            activity?.SetTag(SynapseActivityNames.TagAttempt, attempt);

            long startTimestamp = Stopwatch.GetTimestamp();

            try
            {
                await handler(envelope, context, cancellationToken);
                SynapseDiagnostics.DispatchCount.Add(1);
                SynapseDiagnostics.DispatchLatency.Record(
                    Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds);
                return;
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                SynapseDiagnostics.DispatchFailures.Add(1);
                activity?.SetStatus(ActivityStatusCode.Error, exception.Message);
                activity?.SetTag(SynapseActivityNames.TagErrorType, exception.GetType().FullName);

                FailureDecision decision = await failurePolicy.OnFailureAsync(
                    new FailureContext
                    {
                        TypeName = context.TypeName,
                        MessageId = context.MessageId,
                        Attempt = attempt,
                        Exception = exception,
                        EventContext = context
                    },
                    cancellationToken);

                switch (decision)
                {
                    case FailureDecision.Retry:
                        TimeSpan delay = ResolveBackoffDelay(failurePolicy, attempt);
                        if (delay > TimeSpan.Zero)
                        {
                            await Task.Delay(delay, cancellationToken);
                        }
                        attempt++;
                        continue;

                    case FailureDecision.DeadLetter:
                        if (deadLetterSink is not null)
                        {
                            DeadLetterDestination? destination = ResolveDeadLetterDestination(failurePolicy);
                            if (destination is not null)
                            {
                                IEventContext deadLetterContext = context is PublishContext publishContext
                                    ? new PublishContext
                                    {
                                        TypeName = publishContext.TypeName,
                                        MessageId = publishContext.MessageId,
                                        Attempt = attempt,
                                        Headers = publishContext.Headers,
                                        SourceNode = publishContext.SourceNode
                                    }
                                    : context;
                                await deadLetterSink(destination, envelope!, deadLetterContext, cancellationToken);
                                SynapseDiagnostics.DeadLetterCount.Add(1);
                            }
                            else
                            {
                                LogDeadLetterNoDestination(logger, subscriptionId, context.MessageId, context.TypeName);
                            }
                        }
                        else
                        {
                            LogDeadLetterNoSink(logger, subscriptionId, context.MessageId, context.TypeName);
                        }
                        return;

                    case FailureDecision.Drop:
                        LogDroppingMessage(logger, subscriptionId, context.MessageId, context.TypeName, attempt);
                        return;

                    case FailureDecision.Rethrow:
                    default:
                        throw;
                }
            }
        }
    }

    private static TimeSpan ResolveBackoffDelay(IFailurePolicy failurePolicy, int attempt) =>
        failurePolicy switch
        {
            RetryFailurePolicy retry => retry.Backoff.GetDelay(attempt),
            CompositeRetryThenTerminalPolicy composite => composite.Retry.Backoff.GetDelay(attempt),
            _ => TimeSpan.Zero
        };

    private static DeadLetterDestination? ResolveDeadLetterDestination(IFailurePolicy failurePolicy) =>
        failurePolicy switch
        {
            DeadLetterFailurePolicy deadLetterPolicy => deadLetterPolicy.Destination,
            CompositeRetryThenTerminalPolicy composite => composite.Destination,
            _ => null
        };

    [LoggerMessage(
        Level = LogLevel.Warning,
        Message = "Handler {SubscriptionId} returned DeadLetter for message {MessageId} of type {TypeName} but the failure policy did not resolve a dead-letter destination; message dropped.")]
    private static partial void LogDeadLetterNoDestination(
        ILogger logger,
        SubscriptionId subscriptionId,
        Guid messageId,
        string typeName);

    [LoggerMessage(
        Level = LogLevel.Warning,
        Message = "Handler {SubscriptionId} dead-lettered message {MessageId} of type {TypeName} but no DLQ sink is configured; message dropped.")]
    private static partial void LogDeadLetterNoSink(
        ILogger logger,
        SubscriptionId subscriptionId,
        Guid messageId,
        string typeName);

    [LoggerMessage(
        Level = LogLevel.Debug,
        Message = "Handler {SubscriptionId} dropping message {MessageId} of type {TypeName} after attempt {Attempt}.")]
    private static partial void LogDroppingMessage(
        ILogger logger,
        SubscriptionId subscriptionId,
        Guid messageId,
        string typeName,
        int attempt);
}

public delegate Task DeadLetterSink(
    DeadLetterDestination destination,
    object envelope,
    IEventContext context,
    CancellationToken cancellationToken);
