namespace Rymote.Synapse.Persistence.File.Internal;

internal sealed record RecordReadOk(
    LoggedEnvelopeRecord Record,
    int TotalBytesConsumed) : RecordReadResult;
