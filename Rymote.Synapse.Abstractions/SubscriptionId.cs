using System.Security.Cryptography;
using System.Text;

namespace Rymote.Synapse;

public readonly record struct SubscriptionId(Guid Value)
{
    private static readonly Guid SynapseNamespace = new("f6d8a8f0-7c4d-4b2e-9d3f-a0c5e1f0b2a4");

    public static SubscriptionId NewIdentity() => new(Guid.CreateVersion7());

    public static SubscriptionId FromPeerTopic(NodeIdentity peer, string typeName)
    {
        ArgumentException.ThrowIfNullOrEmpty(typeName);

        Span<byte> namespaceBytes = stackalloc byte[16];
        Span<byte> peerBytes = stackalloc byte[16];
        SynapseNamespace.TryWriteBytes(namespaceBytes);
        peer.Value.TryWriteBytes(peerBytes);

        byte[] typeNameBytes = Encoding.UTF8.GetBytes(typeName);
        byte[] input = new byte[16 + 16 + 1 + typeNameBytes.Length];
        namespaceBytes.CopyTo(input);
        peerBytes.CopyTo(input.AsSpan(16));
        input[32] = (byte)'/';
        typeNameBytes.CopyTo(input.AsSpan(33));

        Span<byte> hash = stackalloc byte[20];
#pragma warning disable CA5350 // SHA1 used for deterministic GUID v5 derivation, not security
        SHA1.HashData(input, hash);
#pragma warning restore CA5350

        Span<byte> guidBytes = stackalloc byte[16];
        hash[..16].CopyTo(guidBytes);
        guidBytes[6] = (byte)((guidBytes[6] & 0x0F) | 0x50); // version 5
        guidBytes[8] = (byte)((guidBytes[8] & 0x3F) | 0x80); // RFC 4122 variant

        return new SubscriptionId(new Guid(guidBytes));
    }

    public override string ToString() => Value.ToString("N");
}
