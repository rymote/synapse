using System.Security.Cryptography;
using System.Text;
using Rymote.Synapse;

namespace Rymote.Synapse.Cluster.Gossip.Internal;

internal static class GossipNodeIdentityResolver
{
    internal static readonly Guid GossipNamespaceGuid = new("c3f5e7a2-8d4b-4f1c-92e0-3a8b7c5d2e6f");

    public static NodeIdentity ResolveIdentity(string dataDirectory)
    {
        string? synapseNodeId = Environment.GetEnvironmentVariable("SYNAPSE_NODE_ID");
        if (!string.IsNullOrEmpty(synapseNodeId))
        {
            return new NodeIdentity(ComputeVersion5Guid(GossipNamespaceGuid, synapseNodeId));
        }

        string? hostName = Environment.GetEnvironmentVariable("HOSTNAME");
        if (!string.IsNullOrEmpty(hostName))
        {
            return new NodeIdentity(ComputeVersion5Guid(GossipNamespaceGuid, hostName));
        }

        return ResolveFromFileOrGenerate(dataDirectory);
    }

    private static NodeIdentity ResolveFromFileOrGenerate(string dataDirectory)
    {
        string filePath = Path.Combine(dataDirectory, "gossip-node-id");

        if (File.Exists(filePath))
        {
            string stored = File.ReadAllText(filePath).Trim();
            if (Guid.TryParse(stored, out Guid parsedGuid))
            {
                return new NodeIdentity(parsedGuid);
            }
        }

        Guid generatedGuid = Guid.NewGuid();
        Directory.CreateDirectory(dataDirectory);
        File.WriteAllText(filePath, generatedGuid.ToString());
        return new NodeIdentity(generatedGuid);
    }

    internal static Guid ComputeVersion5Guid(Guid namespaceGuid, string name)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);

        Span<byte> namespaceBytes = stackalloc byte[16];
        namespaceGuid.TryWriteBytes(namespaceBytes);

        byte[] nameBytes = Encoding.UTF8.GetBytes(name);
        byte[] input = new byte[16 + nameBytes.Length];
        namespaceBytes.CopyTo(input);
        nameBytes.CopyTo(input.AsSpan(16));

        Span<byte> hash = stackalloc byte[20];
#pragma warning disable CA5350 // SHA1 used for deterministic GUID v5 derivation, not security
        SHA1.HashData(input, hash);
#pragma warning restore CA5350

        Span<byte> guidBytes = stackalloc byte[16];
        hash[..16].CopyTo(guidBytes);
        guidBytes[6] = (byte)((guidBytes[6] & 0x0F) | 0x50); // version 5
        guidBytes[8] = (byte)((guidBytes[8] & 0x3F) | 0x80); // RFC 4122 variant

        return new Guid(guidBytes);
    }
}
