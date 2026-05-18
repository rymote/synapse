using System.Collections.Immutable;
using System.Net;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;

namespace Rymote.Synapse.Cluster.Gossip.Internal;

internal sealed class GossipMembershipTable
{
    private readonly object _tableLock = new();
    private readonly Dictionary<Guid, GossipPeerState> _peers = [];
    private readonly Func<DateTimeOffset> _nowProvider;
    private readonly double _suspectAfterSeconds;
    private readonly double _deadAfterSeconds;

    public GossipMembershipTable(
        double suspectAfterSeconds,
        double deadAfterSeconds,
        Func<DateTimeOffset>? nowProvider = null)
    {
        _suspectAfterSeconds = suspectAfterSeconds;
        _deadAfterSeconds = deadAfterSeconds;
        _nowProvider = nowProvider ?? (() => DateTimeOffset.UtcNow);
    }

    public PeerUpdateResult Update(
        Guid identity,
        IPEndPoint endPoint,
        IEnumerable<string> subscriptions,
        DateTimeOffset now)
    {
        lock (_tableLock)
        {
            if (_peers.TryGetValue(identity, out GossipPeerState? existing))
            {
                existing.EndPoint = endPoint;
                existing.LastSeen = now;
                existing.Subscriptions = subscriptions.ToImmutableHashSet();
                bool wasNotAlive = existing.Health != NodeHealth.Alive;
                existing.Health = NodeHealth.Alive;
                return wasNotAlive ? PeerUpdateResult.RecoveredToAlive : PeerUpdateResult.HeartbeatRefreshed;
            }
            else
            {
                _peers[identity] = new GossipPeerState(new NodeIdentity(identity), endPoint, now)
                {
                    Subscriptions = subscriptions.ToImmutableHashSet()
                };
                return PeerUpdateResult.NewlyAdded;
            }
        }
    }

    public bool TryLearnPeer(Guid identity, IPEndPoint endPoint)
    {
        lock (_tableLock)
        {
            if (_peers.ContainsKey(identity))
            {
                return false;
            }

            _peers[identity] = new GossipPeerState(new NodeIdentity(identity), endPoint, _nowProvider());
            return true;
        }
    }

    public IReadOnlyList<MembershipChange> Tick(DateTimeOffset now)
    {
        List<MembershipChange> changes = [];
        List<Guid> deadPeerIdentities = [];

        lock (_tableLock)
        {
            foreach (GossipPeerState peerState in _peers.Values)
            {
                double secondsSinceLastSeen = (now - peerState.LastSeen).TotalSeconds;

                if (secondsSinceLastSeen >= _deadAfterSeconds && peerState.Health != NodeHealth.Dead)
                {
                    peerState.Health = NodeHealth.Dead;
                    GossipNodeDescriptor descriptor = BuildDescriptor(peerState);
                    changes.Add(new MembershipChange(descriptor, MembershipChangeKind.Left));
                    deadPeerIdentities.Add(peerState.Identity.Value);
                }
                else if (secondsSinceLastSeen >= _suspectAfterSeconds && peerState.Health == NodeHealth.Alive)
                {
                    peerState.Health = NodeHealth.Suspect;
                    GossipNodeDescriptor descriptor = BuildDescriptor(peerState);
                    changes.Add(new MembershipChange(descriptor, MembershipChangeKind.Updated));
                }
            }

            foreach (Guid deadIdentity in deadPeerIdentities)
            {
                _peers.Remove(deadIdentity);
            }
        }

        return changes;
    }

    public IReadOnlyList<GossipPeerState> Snapshot()
    {
        lock (_tableLock)
        {
            return [.. _peers.Values];
        }
    }

    public IReadOnlyList<IPEndPoint> GetAllKnownEndPoints()
    {
        lock (_tableLock)
        {
            return _peers.Values.Select(peerState => peerState.EndPoint).ToList();
        }
    }

    private static GossipNodeDescriptor BuildDescriptor(GossipPeerState peerState) =>
        new(peerState.Identity, peerState.EndPoint, peerState.Health, peerState.Subscriptions);
}
