namespace Rymote.Synapse;

public sealed class PublishOptions
{
    public Guid? CorrelationId { get; init; }
    public string? PartitionKey { get; init; }
    public IDictionary<string, string>? Headers { get; init; }
}
