namespace Rymote.Synapse.Internal;

using System.Buffers;
using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Reflection;
using Rymote.Synapse;
using Rymote.Synapse.Serialization;

internal static class EnvelopeReconstructor
{
    private static readonly ConcurrentDictionary<Type, Func<object, EnvelopeHeader, object>> _envelopeBuilders = new();
    private static readonly ConcurrentDictionary<Type, Func<ISerializer, ReadOnlyMemory<byte>, object>> _deserializers = new();

    public static object BuildEnvelope(Type payloadType, object payload, EnvelopeHeader header)
    {
        Func<object, EnvelopeHeader, object> builder = _envelopeBuilders.GetOrAdd(payloadType, BuildEnvelopeFactory);
        return builder(payload, header);
    }

    public static object Deserialize(Type payloadType, ISerializer serializer, ReadOnlyMemory<byte> payload)
    {
        Func<ISerializer, ReadOnlyMemory<byte>, object> deserializer =
            _deserializers.GetOrAdd(payloadType, BuildDeserializer);
        return deserializer(serializer, payload);
    }

    public static object BuildDeadLetterEnvelope(
        Type payloadType,
        object originalEnvelope,
        string destinationName,
        string lastExceptionType,
        string lastExceptionMessage,
        int attempts)
    {
        Type deadLetterType = typeof(DeadLetterEnvelope<>).MakeGenericType(payloadType);

        return Activator.CreateInstance(deadLetterType) is { } instance
            ? PopulateDeadLetterEnvelope(deadLetterType, instance, originalEnvelope, destinationName,
                lastExceptionType, lastExceptionMessage, attempts)
            : throw new InvalidOperationException($"Cannot construct {deadLetterType.FullName}.");
    }

    private static Func<object, EnvelopeHeader, object> BuildEnvelopeFactory(Type payloadType)
    {
        Type envelopeType = typeof(Envelope<>).MakeGenericType(payloadType);

        ParameterExpression payloadParameter = Expression.Parameter(typeof(object), "payload");
        ParameterExpression headerParameter = Expression.Parameter(typeof(EnvelopeHeader), "header");

        MemberInitExpression init = Expression.MemberInit(
            Expression.New(envelopeType),
            Expression.Bind(envelopeType.GetProperty(nameof(Envelope<object>.Payload))!,
                Expression.Convert(payloadParameter, payloadType)),
            Expression.Bind(envelopeType.GetProperty(nameof(Envelope<object>.MessageId))!,
                Expression.Property(headerParameter, nameof(EnvelopeHeader.MessageId))),
            Expression.Bind(envelopeType.GetProperty(nameof(Envelope<object>.Timestamp))!,
                Expression.Property(headerParameter, nameof(EnvelopeHeader.Timestamp))),
            Expression.Bind(envelopeType.GetProperty(nameof(Envelope<object>.CorrelationId))!,
                Expression.Property(headerParameter, nameof(EnvelopeHeader.CorrelationId))),
            Expression.Bind(envelopeType.GetProperty(nameof(Envelope<object>.PartitionKey))!,
                Expression.Property(headerParameter, nameof(EnvelopeHeader.PartitionKey))),
            Expression.Bind(envelopeType.GetProperty(nameof(Envelope<object>.Headers))!,
                Expression.Property(headerParameter, nameof(EnvelopeHeader.Headers))),
            Expression.Bind(envelopeType.GetProperty(nameof(Envelope<object>.TraceParent))!,
                Expression.Property(headerParameter, nameof(EnvelopeHeader.TraceParent))),
            Expression.Bind(envelopeType.GetProperty(nameof(Envelope<object>.TraceState))!,
                Expression.Property(headerParameter, nameof(EnvelopeHeader.TraceState))));

        UnaryExpression boxed = Expression.Convert(init, typeof(object));
        return Expression.Lambda<Func<object, EnvelopeHeader, object>>(boxed, payloadParameter, headerParameter).Compile();
    }

    private static Func<ISerializer, ReadOnlyMemory<byte>, object> BuildDeserializer(Type payloadType)
    {
        MethodInfo openMethod = typeof(ISerializer).GetMethod(nameof(ISerializer.Deserialize))!;
        MethodInfo closedMethod = openMethod.MakeGenericMethod(payloadType);

        ParameterExpression serializerParameter = Expression.Parameter(typeof(ISerializer), "serializer");
        ParameterExpression bytesParameter = Expression.Parameter(typeof(ReadOnlyMemory<byte>), "bytes");

        ConstructorInfo readOnlySequenceCtor =
            typeof(ReadOnlySequence<byte>).GetConstructor([typeof(ReadOnlyMemory<byte>)])!;

        MethodCallExpression call = Expression.Call(
            serializerParameter,
            closedMethod,
            Expression.New(readOnlySequenceCtor, bytesParameter));

        UnaryExpression boxed = Expression.Convert(call, typeof(object));
        return Expression.Lambda<Func<ISerializer, ReadOnlyMemory<byte>, object>>(
            boxed, serializerParameter, bytesParameter).Compile();
    }

    private static object PopulateDeadLetterEnvelope(
        Type deadLetterType,
        object instance,
        object originalEnvelope,
        string destinationName,
        string lastExceptionType,
        string lastExceptionMessage,
        int attempts)
    {
        deadLetterType.GetProperty("Original")!.SetValue(instance, originalEnvelope);
        deadLetterType.GetProperty("DestinationName")!.SetValue(instance, destinationName);
        deadLetterType.GetProperty("LastExceptionType")!.SetValue(instance, lastExceptionType);
        deadLetterType.GetProperty("LastExceptionMessage")!.SetValue(instance, lastExceptionMessage);
        deadLetterType.GetProperty("Attempts")!.SetValue(instance, attempts);
        deadLetterType.GetProperty("DeadLetteredAt")!.SetValue(instance, DateTimeOffset.UtcNow);
        return instance;
    }
}
