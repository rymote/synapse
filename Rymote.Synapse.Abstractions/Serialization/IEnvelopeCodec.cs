namespace Rymote.Synapse.Serialization;

using System.Buffers;

public interface IEnvelopeCodec
{
    void WriteEnvelope(
        EnvelopeHeader header,
        ReadOnlySpan<byte> payloadBytes,
        IBufferWriter<byte> writer);

    (EnvelopeHeader Header, ReadOnlySequence<byte> Payload) ReadEnvelope(
        ReadOnlySequence<byte> bytes);
}
