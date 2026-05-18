using MessagePack;
using Rymote.Synapse;

namespace Rymote.Synapse.Persistence.File.Internal;

[MessagePackObject]
internal sealed class LoggedEnvelopeRecord
{
    [Key(0)]
    public EnvelopeHeader Header { get; set; } = default!;

    [Key(1)]
    public byte[] PayloadBytes { get; set; } = [];

    [Key(2)]
    public long AppendedAtTicks { get; set; }
}
