namespace Rymote.Synapse.Serialization.MessagePack;

using global::MessagePack;

[MessagePackObject]
internal sealed class EnvelopeHeaderSurrogate
{
    [Key(0)] public string TypeName { get; set; } = string.Empty;
    [Key(1)] public byte[] MessageId { get; set; } = [];
    [Key(2)] public long TimestampUnixMilliseconds { get; set; }
    [Key(3)] public byte[]? CorrelationId { get; set; }
    [Key(4)] public string? PartitionKey { get; set; }
    [Key(5)] public string? TraceParent { get; set; }
    [Key(6)] public string? TraceState { get; set; }
    [Key(7)] public Dictionary<string, string>? Headers { get; set; }
    [Key(8)] public byte DispatchHint { get; set; }
    [Key(9)] public int Attempt { get; set; }
}
