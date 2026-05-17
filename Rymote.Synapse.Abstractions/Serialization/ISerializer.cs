namespace Rymote.Synapse.Serialization;

using System.Buffers;

public interface ISerializer
{
    void Serialize<TPayload>(TPayload payload, IBufferWriter<byte> writer);
    TPayload Deserialize<TPayload>(ReadOnlySequence<byte> bytes);
}
