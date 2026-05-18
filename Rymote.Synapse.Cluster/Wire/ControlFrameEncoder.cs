using MessagePack;
using MessagePack.Resolvers;

namespace Rymote.Synapse.Cluster.Wire;

internal static class ControlFrameEncoder
{
    private static readonly MessagePackSerializerOptions SerializerOptions =
        MessagePackSerializerOptions.Standard
            .WithResolver(ContractlessStandardResolverAllowPrivate.Instance);

    public static byte[] EncodeUpdate(SubscriptionUpdate update)
    {
        byte[] body = MessagePackSerializer.Serialize(update, SerializerOptions);
        byte[] result = new byte[1 + body.Length];
        result[0] = (byte)ControlMessageKind.SubscriptionUpdate;
        body.CopyTo(result, 1);
        return result;
    }

    public static byte[] EncodeSnapshot(SubscriptionSnapshot snapshot)
    {
        byte[] body = MessagePackSerializer.Serialize(snapshot, SerializerOptions);
        byte[] result = new byte[1 + body.Length];
        result[0] = (byte)ControlMessageKind.SubscriptionSnapshot;
        body.CopyTo(result, 1);
        return result;
    }

    public static (ControlMessageKind Kind, ReadOnlyMemory<byte> Body) Decode(ReadOnlyMemory<byte> payload)
    {
        if (payload.Length == 0)
        {
            throw new InvalidOperationException("Control frame payload is empty.");
        }

        ControlMessageKind kind = (ControlMessageKind)payload.Span[0];
        ReadOnlyMemory<byte> body = payload[1..];
        return (kind, body);
    }

    public static SubscriptionSnapshot DecodeSnapshot(ReadOnlyMemory<byte> body) =>
        MessagePackSerializer.Deserialize<SubscriptionSnapshot>(body, SerializerOptions);

    public static SubscriptionUpdate DecodeUpdate(ReadOnlyMemory<byte> body) =>
        MessagePackSerializer.Deserialize<SubscriptionUpdate>(body, SerializerOptions);

    public static ClusterAck DecodeAck(ReadOnlyMemory<byte> payload) =>
        MessagePackSerializer.Deserialize<ClusterAck>(payload, SerializerOptions);

    public static byte[] EncodeAck(ClusterAck ack) =>
        MessagePackSerializer.Serialize(ack, SerializerOptions);
}
