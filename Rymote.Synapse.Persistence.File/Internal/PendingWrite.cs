using Rymote.Synapse.Persistence;

namespace Rymote.Synapse.Persistence.File.Internal;

internal sealed class PendingWrite
{
    public required byte[] EncodedBytes { get; init; }
    public required TaskCompletionSource<LogPosition> Completion { get; init; }
}
