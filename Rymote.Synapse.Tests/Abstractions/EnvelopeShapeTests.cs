namespace Rymote.Synapse.Tests.Abstractions;

using System.Collections.Immutable;
using Rymote.Synapse.Dispatch;
using Shouldly;
using Xunit;

public class EnvelopeShapeTests
{
    [Fact]
    public void Envelope_DefaultsHeadersToEmptyImmutableDictionary()
    {
        Envelope<string> envelope = new()
        {
            Payload = "value",
            MessageId = Guid.CreateVersion7(),
            Timestamp = DateTimeOffset.UtcNow
        };

        envelope.Headers.ShouldBeEmpty();
        envelope.Headers.ShouldBeOfType<ImmutableDictionary<string, string>>();
    }

    [Fact]
    public void EnvelopeHeader_DefaultsHeadersToEmptyImmutableDictionary()
    {
        EnvelopeHeader header = new()
        {
            TypeName = "T/v1",
            MessageId = Guid.CreateVersion7(),
            Timestamp = DateTimeOffset.UtcNow
        };

        header.Headers.ShouldBeEmpty();
        header.DispatchHint.ShouldBe(DispatchHint.Unspecified);
        header.Attempt.ShouldBe(0);
    }
}
