using MessagePack;

namespace Rymote.Synapse.Persistence.File.Internal;

[MessagePackObject]
internal sealed class CursorEntry
{
    [Key(0)] public Guid SubscriptionId { get; set; }
    [Key(1)] public ulong PositionValue { get; set; }
}
