namespace Rymote.Synapse.Persistence.File.Internal;

internal sealed record RecordReadCorrupt(
    string Reason,
    long Offset) : RecordReadResult;
