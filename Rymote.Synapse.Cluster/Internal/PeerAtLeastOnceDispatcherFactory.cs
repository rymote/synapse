using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Cluster.Dispatch;
using Rymote.Synapse.Cluster.Peer;
using Rymote.Synapse.Dispatch;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Serialization;

namespace Rymote.Synapse.Cluster.Internal;

internal sealed class PeerAtLeastOnceDispatcherFactory : IAsyncDisposable
{
    private readonly SynapseBusOptions _busOptions;
    private readonly ITypeRegistry _typeRegistry;
    private readonly IMessageLog? _log;
    private readonly IEnvelopeCodec _envelopeCodec;
    private readonly ClusterOptions _clusterOptions;
    private readonly ILoggerFactory _loggerFactory;
    private readonly DeadPeerDrainer? _deadPeerDrainer;
    private readonly ConcurrentDictionary<(NodeIdentity PeerIdentity, string TypeName), PeerAtLeastOnceDispatcher> _dispatchers = new();
    private readonly ConcurrentDictionary<(NodeIdentity PeerIdentity, string TypeName), LogPosition> _lastKnownCursors = new();
    private int _disposed;

    public PeerAtLeastOnceDispatcherFactory(
        SynapseBusOptions busOptions,
        ITypeRegistry typeRegistry,
        IMessageLog? log,
        IEnvelopeCodec envelopeCodec,
        ClusterOptions clusterOptions,
        ILoggerFactory loggerFactory,
        DeadPeerDrainer? deadPeerDrainer = null)
    {
        _busOptions = busOptions ?? throw new ArgumentNullException(nameof(busOptions));
        _typeRegistry = typeRegistry ?? throw new ArgumentNullException(nameof(typeRegistry));
        _log = log;
        _envelopeCodec = envelopeCodec ?? throw new ArgumentNullException(nameof(envelopeCodec));
        _clusterOptions = clusterOptions ?? throw new ArgumentNullException(nameof(clusterOptions));
        _loggerFactory = loggerFactory ?? throw new ArgumentNullException(nameof(loggerFactory));
        _deadPeerDrainer = deadPeerDrainer;
    }

    public void EnsureForPeerTopic(ClusterPeer peer, string typeName)
    {
        if (_log is null) return;
        if (!IsAtLeastOncePolicy(typeName)) return;

        (NodeIdentity, string) key = (peer.RemoteIdentity, typeName);
        _dispatchers.GetOrAdd(key, _ => new PeerAtLeastOnceDispatcher(
            peer,
            typeName,
            _log,
            _envelopeCodec,
            _clusterOptions.AtLeastOnceAckTimeout,
            _loggerFactory.CreateLogger<PeerAtLeastOnceDispatcher>()));
    }

    public async Task RemoveForPeerTopicAsync(NodeIdentity peerIdentity, string typeName)
    {
        (NodeIdentity, string) key = (peerIdentity, typeName);
        if (_dispatchers.TryRemove(key, out PeerAtLeastOnceDispatcher? dispatcher))
        {
            await dispatcher.DisposeAsync();
        }
    }

    public async Task RemoveAllForPeerAsync(NodeIdentity peerIdentity)
    {
        List<(NodeIdentity, string)> keysToRemove = [];
        foreach ((NodeIdentity, string) key in _dispatchers.Keys)
        {
            if (key.Item1 == peerIdentity)
            {
                keysToRemove.Add(key);
            }
        }

        foreach ((NodeIdentity, string) key in keysToRemove)
        {
            if (_dispatchers.TryRemove(key, out PeerAtLeastOnceDispatcher? dispatcher))
            {
                _lastKnownCursors[key] = dispatcher.Cursor;
                await dispatcher.DisposeAsync();
            }
        }
    }

    public async Task DrainAndRemoveAllForDeadPeerAsync(NodeIdentity peerIdentity, CancellationToken cancellationToken)
    {
        if (_deadPeerDrainer is null) return;

        HashSet<string> typeNamesToDrain = [];

        List<(NodeIdentity, string)> activeKeysToRemove = [];
        foreach ((NodeIdentity, string) key in _dispatchers.Keys)
        {
            if (key.Item1 == peerIdentity)
            {
                activeKeysToRemove.Add(key);
                typeNamesToDrain.Add(key.Item2);
            }
        }

        foreach ((NodeIdentity, string) key in activeKeysToRemove)
        {
            if (_dispatchers.TryRemove(key, out PeerAtLeastOnceDispatcher? dispatcher))
            {
                _lastKnownCursors[key] = dispatcher.Cursor;
                await dispatcher.DisposeAsync();
            }
        }

        foreach ((NodeIdentity, string) savedKey in _lastKnownCursors.Keys)
        {
            if (savedKey.Item1 == peerIdentity)
            {
                typeNamesToDrain.Add(savedKey.Item2);
            }
        }

        foreach (string typeName in typeNamesToDrain)
        {
            (NodeIdentity, string) lookupKey = (peerIdentity, typeName);
            LogPosition cursor = _lastKnownCursors.TryGetValue(lookupKey, out LogPosition savedCursor)
                ? savedCursor
                : new LogPosition(0);

            await _deadPeerDrainer.DrainAsync(peerIdentity, typeName, cursor, cancellationToken);
            _lastKnownCursors.TryRemove(lookupKey, out _);
        }
    }

    public bool TryGetDispatcher(NodeIdentity peerIdentity, string typeName, out PeerAtLeastOnceDispatcher? dispatcher)
    {
        return _dispatchers.TryGetValue((peerIdentity, typeName), out dispatcher);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;

        foreach (PeerAtLeastOnceDispatcher dispatcher in _dispatchers.Values)
        {
            await dispatcher.DisposeAsync();
        }
        _dispatchers.Clear();
    }

    private bool IsAtLeastOncePolicy(string typeName)
    {
        try
        {
            Type runtimeType = _typeRegistry.ResolveType(typeName);
            MessageTypeOptions typeOptions = _busOptions.GetOrAdd(runtimeType);
            return typeOptions.Dispatch is DispatchPolicy.AtLeastOnce;
        }
        catch (KeyNotFoundException)
        {
            return false;
        }
    }
}
