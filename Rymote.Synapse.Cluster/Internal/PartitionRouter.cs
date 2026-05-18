using System.Buffers.Binary;
using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;

namespace Rymote.Synapse.Cluster.Internal;

internal static class PartitionRouter
{
    public static NodeIdentity PickOne(string partitionKey, ImmutableHashSet<NodeIdentity> candidates)
    {
        ArgumentException.ThrowIfNullOrEmpty(partitionKey);
        if (candidates.Count == 0)
        {
            throw new InvalidOperationException("Cannot pick from an empty candidate set.");
        }
        if (candidates.Count == 1)
        {
            return candidates.Single();
        }

        byte[] keyBytes = Encoding.UTF8.GetBytes(partitionKey);
        NodeIdentity winner = default;
        ulong highestHash = 0;
        bool first = true;

        foreach (NodeIdentity candidate in candidates)
        {
            ulong hash = ComputeHash(keyBytes, candidate);
            if (first || hash > highestHash)
            {
                winner = candidate;
                highestHash = hash;
                first = false;
            }
        }

        return winner;
    }

    private static ulong ComputeHash(byte[] partitionKeyBytes, NodeIdentity candidate)
    {
        Span<byte> candidateBytes = stackalloc byte[16];
        candidate.Value.TryWriteBytes(candidateBytes);

        Span<byte> input = stackalloc byte[partitionKeyBytes.Length + 16];
        partitionKeyBytes.CopyTo(input);
        candidateBytes.CopyTo(input[partitionKeyBytes.Length..]);

        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(input, hash);

        return BinaryPrimitives.ReadUInt64BigEndian(hash[..8]);
    }
}
