namespace Rymote.Synapse.Internal;

using System.Reflection;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Dispatch;

public sealed partial class DeadLetterRouter
{
    private readonly Lazy<ISynapseBus> _lazyBus;
    private readonly ILogger<DeadLetterRouter> _logger;

    public DeadLetterRouter(Lazy<ISynapseBus> lazyBus, ILogger<DeadLetterRouter> logger)
    {
        _lazyBus = lazyBus ?? throw new ArgumentNullException(nameof(lazyBus));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public Task RouteAsync(
        DeadLetterDestination destination,
        object envelopeAsObject,
        IEventContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentNullException.ThrowIfNull(envelopeAsObject);
        ArgumentNullException.ThrowIfNull(context);

        return destination switch
        {
            DeadLetterDestination.Channel channel =>
                RouteToChannelAsync(channel.Name, envelopeAsObject, context, cancellationToken),

            DeadLetterDestination.Custom custom =>
                custom.Handler(
                    new Envelope<object>
                    {
                        Payload = UnwrapIfNeeded(envelopeAsObject),
                        MessageId = context.MessageId,
                        Timestamp = DateTimeOffset.UtcNow
                    },
                    context,
                    cancellationToken),

            _ => Task.CompletedTask
        };
    }

    private Task RouteToChannelAsync(
        string destinationName,
        object envelopeAsObject,
        IEventContext context,
        CancellationToken cancellationToken)
    {
        Type envelopeType = envelopeAsObject.GetType();
        if (!envelopeType.IsGenericType
            || envelopeType.GetGenericTypeDefinition() != typeof(Envelope<>))
        {
            LogUnknownEnvelopeType(_logger, envelopeType.FullName ?? envelopeType.Name);
            return Task.CompletedTask;
        }

        Type payloadType = envelopeType.GetGenericArguments()[0];

        // When HandlerInvoker wraps the actual typed envelope in Envelope<object>,
        // the payload itself is an Envelope<T>. Unwrap to obtain the real typed envelope.
        if (payloadType == typeof(object))
        {
            object? innerPayload = envelopeType.GetProperty(nameof(Envelope<object>.Payload))!
                .GetValue(envelopeAsObject);

            if (innerPayload is not null)
            {
                Type innerType = innerPayload.GetType();
                if (innerType.IsGenericType && innerType.GetGenericTypeDefinition() == typeof(Envelope<>))
                {
                    envelopeAsObject = innerPayload;
                    envelopeType = innerType;
                    payloadType = innerType.GetGenericArguments()[0];
                }
            }
        }

        string lastExceptionType = context.Headers.TryGetValue("synapse.error_type", out string? exceptionType)
            ? exceptionType
            : "Unknown";
        string lastExceptionMessage = context.Headers.TryGetValue("synapse.error_message", out string? exceptionMessage)
            ? exceptionMessage
            : "Handler failed.";

        object deadLetterEnvelope = EnvelopeReconstructor.BuildDeadLetterEnvelope(
            payloadType,
            envelopeAsObject,
            destinationName,
            lastExceptionType,
            lastExceptionMessage,
            context.Attempt);

        MethodInfo publishMethod = typeof(ISynapseBus)
            .GetMethod(nameof(ISynapseBus.PublishAsync))!
            .MakeGenericMethod(typeof(DeadLetterEnvelope<>).MakeGenericType(payloadType));

        Task task = (Task)publishMethod.Invoke(_lazyBus.Value, [deadLetterEnvelope, null, cancellationToken])!;
        return task;
    }

    private static object UnwrapIfNeeded(object envelopeAsObject)
    {
        Type envelopeType = envelopeAsObject.GetType();
        if (!envelopeType.IsGenericType
            || envelopeType.GetGenericTypeDefinition() != typeof(Envelope<>))
        {
            return envelopeAsObject;
        }

        Type payloadType = envelopeType.GetGenericArguments()[0];
        if (payloadType != typeof(object))
        {
            return envelopeAsObject;
        }

        object? innerPayload = envelopeType.GetProperty(nameof(Envelope<object>.Payload))!
            .GetValue(envelopeAsObject);

        if (innerPayload is null)
        {
            return envelopeAsObject;
        }

        Type innerType = innerPayload.GetType();
        return innerType.IsGenericType && innerType.GetGenericTypeDefinition() == typeof(Envelope<>)
            ? innerPayload
            : envelopeAsObject;
    }

    [LoggerMessage(EventId = 5101, Level = LogLevel.Warning,
        Message = "Cannot dead-letter envelope of type {EnvelopeType}: not a generic Envelope<TPayload>.")]
    private static partial void LogUnknownEnvelopeType(ILogger logger, string envelopeType);
}
