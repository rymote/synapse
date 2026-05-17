namespace Rymote.Synapse.Persistence;

public sealed record LoggedEnvelope(
    LogPosition Position,
    EnvelopeHeader Header,
    ReadOnlyMemory<byte> Payload);
