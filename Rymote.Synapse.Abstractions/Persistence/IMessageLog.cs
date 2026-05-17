namespace Rymote.Synapse.Persistence;

public interface IMessageLog
{
    ValueTask<LogPosition> AppendAsync(
        EnvelopeHeader header,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken);

    IAsyncEnumerable<LoggedEnvelope> ReadFromAsync(
        LogPosition cursor,
        CancellationToken cancellationToken);

    ValueTask AcknowledgeAsync(
        SubscriptionId subscription,
        LogPosition position,
        CancellationToken cancellationToken);
}
