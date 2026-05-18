using System.Collections.Concurrent;
using System.Collections.Immutable;

namespace Rymote.Synapse.Cluster.Internal;

internal sealed class InterestTable
{
    private readonly ConcurrentDictionary<string, ImmutableHashSet<NodeIdentity>> _entries = new();
    private readonly ConcurrentDictionary<NodeIdentity, ImmutableHashSet<string>> _peerSubscriptions = new();

    public void OnPeerSnapshot(NodeIdentity peer, IEnumerable<string> typeNames)
    {
        ImmutableHashSet<string> newSet = typeNames.ToImmutableHashSet();
        ImmutableHashSet<string> oldSet = _peerSubscriptions.TryGetValue(peer, out ImmutableHashSet<string>? existing)
            ? existing
            : ImmutableHashSet<string>.Empty;

        _peerSubscriptions[peer] = newSet;

        foreach (string typeName in newSet)
        {
            _entries.AddOrUpdate(typeName,
                _ => ImmutableHashSet.Create(peer),
                (_, set) => set.Add(peer));
        }

        foreach (string typeName in oldSet.Except(newSet))
        {
            _entries.AddOrUpdate(typeName,
                _ => ImmutableHashSet<NodeIdentity>.Empty,
                (_, set) => set.Remove(peer));
        }
    }

    public void OnPeerUpdate(NodeIdentity peer, string typeName, bool added)
    {
        if (added)
        {
            _entries.AddOrUpdate(typeName,
                _ => ImmutableHashSet.Create(peer),
                (_, set) => set.Add(peer));

            _peerSubscriptions.AddOrUpdate(peer,
                _ => ImmutableHashSet.Create(typeName),
                (_, set) => set.Add(typeName));
        }
        else
        {
            _entries.AddOrUpdate(typeName,
                _ => ImmutableHashSet<NodeIdentity>.Empty,
                (_, set) => set.Remove(peer));

            _peerSubscriptions.AddOrUpdate(peer,
                _ => ImmutableHashSet<string>.Empty,
                (_, set) => set.Remove(typeName));
        }
    }

    public void OnPeerRemoved(NodeIdentity peer)
    {
        if (_peerSubscriptions.TryRemove(peer, out ImmutableHashSet<string>? typeNames))
        {
            foreach (string typeName in typeNames)
            {
                _entries.AddOrUpdate(typeName,
                    _ => ImmutableHashSet<NodeIdentity>.Empty,
                    (_, set) => set.Remove(peer));
            }
        }
    }

    public ImmutableHashSet<NodeIdentity> GetInterested(string typeName)
    {
        return _entries.TryGetValue(typeName, out ImmutableHashSet<NodeIdentity>? set)
            ? set
            : ImmutableHashSet<NodeIdentity>.Empty;
    }
}
