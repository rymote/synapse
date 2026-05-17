namespace Rymote.Synapse.Internal;

using System.Collections.Immutable;
using System.Diagnostics;

public static class EnvelopeFactory
{
    public static Envelope<TPayload> Create<TPayload>(
        TPayload payload,
        PublishOptions? options)
    {
        Activity? current = Activity.Current;

        IReadOnlyDictionary<string, string> headers = options?.Headers is { Count: > 0 } h
            ? h.ToImmutableDictionary()
            : ImmutableDictionary<string, string>.Empty;

        return new Envelope<TPayload>
        {
            Payload = payload,
            MessageId = Guid.CreateVersion7(),
            Timestamp = DateTimeOffset.UtcNow,
            CorrelationId = options?.CorrelationId,
            PartitionKey = options?.PartitionKey,
            Headers = headers,
            TraceParent = current?.Id,
            TraceState = current?.TraceStateString
        };
    }
}
