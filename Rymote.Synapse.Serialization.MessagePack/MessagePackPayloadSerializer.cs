namespace Rymote.Synapse.Serialization.MessagePack;

using System.Buffers;
using global::MessagePack;

public sealed class MessagePackPayloadSerializer(MessagePackSerializerOptions options) : ISerializer
{
    private readonly MessagePackSerializerOptions _options = options
        ?? throw new ArgumentNullException(nameof(options));

    public void Serialize<TPayload>(TPayload payload, IBufferWriter<byte> writer)
    {
        ArgumentNullException.ThrowIfNull(writer);
        MessagePackSerializer.Serialize(writer, payload, _options);
    }

    public TPayload Deserialize<TPayload>(ReadOnlySequence<byte> bytes)
    {
        return MessagePackSerializer.Deserialize<TPayload>(bytes, _options);
    }
}
