using System.Net;
using System.Security.Cryptography;
using System.Text;
using Rymote.Synapse;

namespace Rymote.Synapse.Cluster.Kubernetes.Internal;

internal static class PodIdentityResolver
{
    internal static readonly Guid KubernetesNamespaceGuid = new("b2a4e3d6-71f8-4e9d-95e2-1a7c4f0b3d5e");

    public static NodeIdentity ResolveIdentity()
    {
        string sourceString = ResolveSourceString();
        Guid deterministicGuid = ComputeVersion5Guid(KubernetesNamespaceGuid, sourceString);
        return new NodeIdentity(deterministicGuid);
    }

    public static IPEndPoint ResolveSelfEndPoint(int port)
    {
        string podIp = Environment.GetEnvironmentVariable("POD_IP")
            ?? throw new InvalidOperationException(
                "Environment variable POD_IP is required but not set. "
                + "Ensure your pod spec sets POD_IP via the Downward API: "
                + "fieldRef.fieldPath: status.podIP");

        if (!IPAddress.TryParse(podIp, out IPAddress? address))
        {
            throw new InvalidOperationException(
                $"Environment variable POD_IP contains an invalid IP address: '{podIp}'.");
        }

        return new IPEndPoint(address, port);
    }

    private static string ResolveSourceString()
    {
        string? synapseNodeId = Environment.GetEnvironmentVariable("SYNAPSE_NODE_ID");
        if (!string.IsNullOrEmpty(synapseNodeId))
        {
            return synapseNodeId;
        }

        string? hostName = Environment.GetEnvironmentVariable("HOSTNAME");
        if (!string.IsNullOrEmpty(hostName))
        {
            return hostName;
        }

        string? podUid = Environment.GetEnvironmentVariable("POD_UID");
        if (!string.IsNullOrEmpty(podUid))
        {
            return podUid;
        }

        throw new InvalidOperationException(
            "Unable to determine pod identity. "
            + "Set environment variable SYNAPSE_NODE_ID, HOSTNAME, or POD_UID "
            + "to a stable per-pod string.");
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
