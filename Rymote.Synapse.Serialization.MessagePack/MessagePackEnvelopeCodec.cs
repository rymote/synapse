namespace Rymote.Synapse.Serialization.MessagePack;

using System.Buffers;
using System.Collections.Immutable;
using global::MessagePack;
using global::MessagePack.Resolvers;
using Rymote.Synapse.Dispatch;

public sealed class MessagePackEnvelopeCodec : IEnvelopeCodec
{
    private static readonly MessagePackSerializerOptions HeaderOptions =
        MessagePackSerializerOptions.Standard.WithResolver(
            CompositeResolver.Create(
                DynamicObjectResolverAllowPrivate.Instance,
                StandardResolver.Instance));

    public void WriteEnvelope(
        EnvelopeHeader header,
        ReadOnlySpan<byte> payloadBytes,
        IBufferWriter<byte> writer)
    {
        ArgumentNullException.ThrowIfNull(header);
        ArgumentNullException.ThrowIfNull(writer);

        MessagePackWriter messagePackWriter = new(writer);
        messagePackWriter.WriteArrayHeader(2);

        EnvelopeHeaderSurrogate surrogate = ToSurrogate(header);
        MessagePackSerializer.Serialize(ref messagePackWriter, surrogate, HeaderOptions);

        messagePackWriter.Write(payloadBytes);
        messagePackWriter.Flush();
    }

    public (EnvelopeHeader Header, ReadOnlySequence<byte> Payload) ReadEnvelope(
        ReadOnlySequence<byte> bytes)
    {
        MessagePackReader reader = new(bytes);
        int outerCount = reader.ReadArrayHeader();
        if (outerCount < 2)
        {
            throw new InvalidOperationException(
                $"Envelope must be a 2-element array; got {outerCount}.");
        }

        EnvelopeHeaderSurrogate surrogate =
            MessagePackSerializer.Deserialize<EnvelopeHeaderSurrogate>(ref reader, HeaderOptions);

        ReadOnlySequence<byte> payload = reader.ReadBytes() ?? ReadOnlySequence<byte>.Empty;

        for (int extraIndex = 2; extraIndex < outerCount; extraIndex++)
        {
            reader.Skip();
        }

        return (FromSurrogate(surrogate), payload);
    }

    private static EnvelopeHeaderSurrogate ToSurrogate(EnvelopeHeader header) => new()
    {
        TypeName = header.TypeName,
        MessageId = header.MessageId.ToByteArray(),
        TimestampUnixMilliseconds = header.Timestamp.ToUnixTimeMilliseconds(),
        CorrelationId = header.CorrelationId?.ToByteArray(),
        PartitionKey = header.PartitionKey,
        TraceParent = header.TraceParent,
        TraceState = header.TraceState,
        Headers = header.Headers.Count == 0
            ? null
            : header.Headers.ToDictionary(pair => pair.Key, pair => pair.Value),
        DispatchHint = (byte)header.DispatchHint,
        Attempt = header.Attempt
    };

    private static EnvelopeHeader FromSurrogate(EnvelopeHeaderSurrogate surrogate) => new()
    {
        TypeName = surrogate.TypeName,
        MessageId = new Guid(surrogate.MessageId),
        Timestamp = DateTimeOffset.FromUnixTimeMilliseconds(surrogate.TimestampUnixMilliseconds),
        CorrelationId = surrogate.CorrelationId is null ? null : new Guid(surrogate.CorrelationId),
        PartitionKey = surrogate.PartitionKey,
        TraceParent = surrogate.TraceParent,
        TraceState = surrogate.TraceState,
        Headers = surrogate.Headers is null or { Count: 0 }
            ? ImmutableDictionary<string, string>.Empty
            : surrogate.Headers.ToImmutableDictionary(),
        DispatchHint = (DispatchHint)surrogate.DispatchHint,
        Attempt = surrogate.Attempt
    };
}
