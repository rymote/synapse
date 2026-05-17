namespace Rymote.Synapse.Tests.Serialization.MessagePack;

using System.Buffers;
using System.Collections.Immutable;
using global::Rymote.Synapse.Serialization.MessagePack;
using Rymote.Synapse.Dispatch;
using Shouldly;
using Xunit;

public class MessagePackEnvelopeCodecTests
{
    private static EnvelopeHeader SampleHeader() => new()
    {
        TypeName = "OrderPlaced/v1",
        MessageId = Guid.Parse("11112222-3333-4444-5555-666677778888"),
        Timestamp = DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_000),
        CorrelationId = Guid.Parse("aaaa1111-2222-3333-4444-555566667777"),
        PartitionKey = "order-42",
        TraceParent = "00-abcd-ef-01",
        TraceState = "vendor=value",
        Headers = ImmutableDictionary<string, string>.Empty
            .Add("tenant", "acme")
            .Add("source", "checkout"),
        DispatchHint = DispatchHint.Synchronous,
        Attempt = 1
    };

    [Fact]
    public void WriteRead_FullHeader_RoundTrips()
    {
        MessagePackEnvelopeCodec codec = new();
        EnvelopeHeader header = SampleHeader();
        byte[] payload = [1, 2, 3, 4, 5];

        ArrayBufferWriter<byte> writer = new();
        codec.WriteEnvelope(header, payload, writer);
        var (decodedHeader, decodedPayload) =
            codec.ReadEnvelope(new ReadOnlySequence<byte>(writer.WrittenMemory));

        decodedHeader.TypeName.ShouldBe(header.TypeName);
        decodedHeader.MessageId.ShouldBe(header.MessageId);
        decodedHeader.Timestamp.ShouldBe(header.Timestamp);
        decodedHeader.CorrelationId.ShouldBe(header.CorrelationId);
        decodedHeader.PartitionKey.ShouldBe(header.PartitionKey);
        decodedHeader.TraceParent.ShouldBe(header.TraceParent);
        decodedHeader.TraceState.ShouldBe(header.TraceState);
        decodedHeader.Headers.ShouldBe(header.Headers);
        decodedHeader.DispatchHint.ShouldBe(header.DispatchHint);
        decodedHeader.Attempt.ShouldBe(header.Attempt);
        decodedPayload.ToArray().ShouldBe(payload);
    }

    [Fact]
    public void WriteRead_NullableFieldsOmitted_RoundTrips()
    {
        MessagePackEnvelopeCodec codec = new();
        EnvelopeHeader header = new()
        {
            TypeName = "T/v1",
            MessageId = Guid.CreateVersion7(),
            Timestamp = DateTimeOffset.UtcNow
        };

        ArrayBufferWriter<byte> writer = new();
        codec.WriteEnvelope(header, ReadOnlySpan<byte>.Empty, writer);
        var (decodedHeader, decodedPayload) =
            codec.ReadEnvelope(new ReadOnlySequence<byte>(writer.WrittenMemory));

        decodedHeader.CorrelationId.ShouldBeNull();
        decodedHeader.PartitionKey.ShouldBeNull();
        decodedHeader.TraceParent.ShouldBeNull();
        decodedHeader.TraceState.ShouldBeNull();
        decodedHeader.Headers.ShouldBeEmpty();
        decodedHeader.DispatchHint.ShouldBe(DispatchHint.Unspecified);
        decodedHeader.Attempt.ShouldBe(0);
        decodedPayload.Length.ShouldBe(0);
    }
}
