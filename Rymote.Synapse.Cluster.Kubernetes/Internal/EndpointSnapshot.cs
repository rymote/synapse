using System.Collections.Immutable;
using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Kubernetes.Internal;

internal sealed record EndpointEntry(NodeIdentity Identity, IPEndPoint EndPoint);

internal sealed class EndpointSnapshot
{
    public static readonly EndpointSnapshot Empty = new(ImmutableList<EndpointEntry>.Empty);

    private readonly ImmutableList<EndpointEntry> _entries;

    public EndpointSnapshot(ImmutableList<EndpointEntry> entries)
    {
        _entries = entries;
    }

    public IReadOnlyList<EndpointEntry> Entries => _entries;

    public IReadOnlyList<INodeDescriptor> ToNodeDescriptors() =>
        _entries
            .Select(entry => (INodeDescriptor)new KubernetesNodeDescriptor(entry.Identity, entry.EndPoint))
            .ToList();

    public IReadOnlyList<MembershipChange> Diff(EndpointSnapshot previous)
    {
        ArgumentNullException.ThrowIfNull(previous);

        Dictionary<string, EndpointEntry> previousByIp = previous._entries
            .ToDictionary(entry => entry.EndPoint.Address.ToString());

        Dictionary<string, EndpointEntry> currentByIp = _entries
            .ToDictionary(entry => entry.EndPoint.Address.ToString());

        List<MembershipChange> changes = [];

        foreach (KeyValuePair<string, EndpointEntry> currentEntry in currentByIp)
        {
            if (!previousByIp.ContainsKey(currentEntry.Key))
            {
                changes.Add(new MembershipChange(
                    new KubernetesNodeDescriptor(currentEntry.Value.Identity, currentEntry.Value.EndPoint),
                    MembershipChangeKind.Joined));
            }
        }

        foreach (KeyValuePair<string, EndpointEntry> previousEntry in previousByIp)
        {
            if (!currentByIp.ContainsKey(previousEntry.Key))
            {
                changes.Add(new MembershipChange(
                    new KubernetesNodeDescriptor(previousEntry.Value.Identity, previousEntry.Value.EndPoint),
                    MembershipChangeKind.Left));
            }
        }

        return changes;
    }
}
