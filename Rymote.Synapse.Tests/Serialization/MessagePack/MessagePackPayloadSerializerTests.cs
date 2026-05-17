namespace Rymote.Synapse.Tests.Serialization.MessagePack;

using System.Buffers;
using System.Globalization;
using global::MessagePack;
using global::Rymote.Synapse.Serialization.MessagePack;
using Shouldly;
using Xunit;

public class MessagePackPayloadSerializerTests
{
    private static readonly string[] SampleTags = ["a", "b", "c"];

    private static MessagePackPayloadSerializer CreateSerializer() =>
        new(MessagePackSerializerOptions.Standard);

    [Fact]
    public void RoundTrip_FlatRecord_PreservesValues()
    {
        MessagePackPayloadSerializer serializer = CreateSerializer();
        FlatPayload original = new("acme", 42, decimal.Parse("19.99", CultureInfo.InvariantCulture));

        ArrayBufferWriter<byte> writer = new();
        serializer.Serialize(original, writer);
        FlatPayload roundTripped =
            serializer.Deserialize<FlatPayload>(new ReadOnlySequence<byte>(writer.WrittenMemory));

        roundTripped.ShouldBe(original);
    }

    [Fact]
    public void RoundTrip_NestedRecord_PreservesValues()
    {
        MessagePackPayloadSerializer serializer = CreateSerializer();
        NestedPayload original = new(new FlatPayload("inner", 1, 0m), SampleTags);

        ArrayBufferWriter<byte> writer = new();
        serializer.Serialize(original, writer);
        NestedPayload roundTripped =
            serializer.Deserialize<NestedPayload>(new ReadOnlySequence<byte>(writer.WrittenMemory));

        roundTripped.Inner.ShouldBe(original.Inner);
        roundTripped.Tags.ShouldBe(original.Tags);
    }

    [Fact]
    public void RoundTrip_LargePayload_DoesNotTruncate()
    {
        MessagePackPayloadSerializer serializer = CreateSerializer();
        byte[] blob = new byte[128 * 1024];
        new Random(42).NextBytes(blob);
        BinaryPayload original = new(blob);

        ArrayBufferWriter<byte> writer = new();
        serializer.Serialize(original, writer);
        BinaryPayload roundTripped =
            serializer.Deserialize<BinaryPayload>(new ReadOnlySequence<byte>(writer.WrittenMemory));

        roundTripped.Data.ShouldBe(original.Data);
    }

    [MessagePackObject(keyAsPropertyName: true)]
    public sealed record FlatPayload(string Name, int Count, decimal Amount);

    [MessagePackObject(keyAsPropertyName: true)]
    public sealed record NestedPayload(FlatPayload Inner, string[] Tags);

    [MessagePackObject(keyAsPropertyName: true)]
    public sealed record BinaryPayload(byte[] Data);
}
