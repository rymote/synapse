using System.Collections.Concurrent;
using System.Collections.Immutable;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Cluster.Peer;
using Rymote.Synapse.Cluster.Wire;
using Rymote.Synapse.Networking;

namespace Rymote.Synapse.Cluster.Internal;

internal sealed partial class SubscriptionPropagator
{
    private readonly ConcurrentDictionary<NodeIdentity, ClusterPeer> _peers;
    private readonly ILogger<SubscriptionPropagator> _logger;
    private long _sequence;
    private ImmutableHashSet<string> _localSubscriptions = ImmutableHashSet<string>.Empty;

    public SubscriptionPropagator(
        ConcurrentDictionary<NodeIdentity, ClusterPeer> peers,
        ILogger<SubscriptionPropagator> logger)
    {
        _peers = peers ?? throw new ArgumentNullException(nameof(peers));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    public void AddLocalSubscription(string typeName)
    {
        while (true)
        {
            ImmutableHashSet<string> current = _localSubscriptions;
            ImmutableHashSet<string> next = current.Add(typeName);
            if (Interlocked.CompareExchange(ref _localSubscriptions, next, current) == current)
            {
                break;
            }
        }

        long sequence = Interlocked.Increment(ref _sequence);
        _ = BroadcastUpdateAsync(typeName, added: true, sequence);
    }

    public void RemoveLocalSubscription(string typeName)
    {
        while (true)
        {
            ImmutableHashSet<string> current = _localSubscriptions;
            ImmutableHashSet<string> next = current.Remove(typeName);
            if (Interlocked.CompareExchange(ref _localSubscriptions, next, current) == current)
            {
                break;
            }
        }

        long sequence = Interlocked.Increment(ref _sequence);
        _ = BroadcastUpdateAsync(typeName, added: false, sequence);
    }

    public async Task SendSnapshotAsync(IStream controlStream, CancellationToken cancellationToken)
    {
        SubscriptionSnapshot snapshot = new()
        {
            TypeNames = _localSubscriptions.ToList(),
            Sequence = Interlocked.Increment(ref _sequence)
        };
        byte[] payload = ControlFrameEncoder.EncodeSnapshot(snapshot);
        await controlStream.SendAsync(payload, FrameKind.Control, cancellationToken);
    }

    private async Task BroadcastUpdateAsync(string typeName, bool added, long sequence)
    {
        SubscriptionUpdate update = new()
        {
            TypeName = typeName,
            Added = added,
            Sequence = sequence
        };
        byte[] payload = ControlFrameEncoder.EncodeUpdate(update);

        foreach (ClusterPeer peer in _peers.Values)
        {
            if (peer.State != ClusterPeerState.Connected || peer.Connection is null)
            {
                continue;
            }

            try
            {
                IStream controlStream = await peer.Connection.OpenStreamAsync(CancellationToken.None);
                await controlStream.SendAsync(payload, FrameKind.Control, CancellationToken.None);
                await controlStream.DisposeAsync();
            }
            catch (Exception sendError)
            {
                LogBroadcastFailed(_logger, sendError, peer.RemoteIdentity, typeName);
            }
        }
    }

    [LoggerMessage(EventId = 8101, Level = LogLevel.Debug,
        Message = "Failed to broadcast subscription update for {TypeName} to peer {RemoteIdentity}.")]
    private static partial void LogBroadcastFailed(ILogger logger, Exception exception, NodeIdentity remoteIdentity, string typeName);
}
