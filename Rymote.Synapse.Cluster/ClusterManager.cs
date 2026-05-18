using System.Collections.Concurrent;
using System.Net;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Cluster.Internal;
using Rymote.Synapse.Cluster.Peer;
using Rymote.Synapse.Cluster.Wire;
using Rymote.Synapse.Networking;
using Rymote.Synapse.Serialization;

namespace Rymote.Synapse.Cluster;

internal sealed partial class ClusterManager : IAsyncDisposable
{
    private readonly ClusterOptions _options;
    private readonly ITransport _transport;
    private readonly IMembershipProvider _membershipProvider;
    private readonly Lazy<ISynapseBus> _lazyBus;
    private readonly ITypeRegistry _typeRegistry;
    private readonly ISerializer _serializer;
    private readonly IEnvelopeCodec _envelopeCodec;
    private readonly ClusterAckRegistry _ackRegistry;
    private SubscriptionPropagator? _subscriptionPropagator;
    private PeerAtLeastOnceDispatcherFactory? _dispatcherFactory;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ILogger<ClusterManager> _logger;
    private readonly ConcurrentDictionary<NodeIdentity, ClusterPeer> _peers = new();
    private readonly ConcurrentBag<Task> _backgroundTasks = [];
    private readonly CancellationTokenSource _lifetime = new();
    private IListener? _listener;
    private Task? _acceptTask;
    private int _disposed;

    public ClusterManager(
        ClusterOptions options,
        ITransport transport,
        IMembershipProvider membershipProvider,
        Lazy<ISynapseBus> lazyBus,
        ITypeRegistry typeRegistry,
        ISerializer serializer,
        IEnvelopeCodec envelopeCodec,
        ClusterAckRegistry ackRegistry,
        ILoggerFactory loggerFactory)
    {
        _options = options;
        _transport = transport;
        _membershipProvider = membershipProvider;
        _lazyBus = lazyBus ?? throw new ArgumentNullException(nameof(lazyBus));
        _typeRegistry = typeRegistry;
        _serializer = serializer;
        _envelopeCodec = envelopeCodec;
        _ackRegistry = ackRegistry ?? throw new ArgumentNullException(nameof(ackRegistry));
        _loggerFactory = loggerFactory;
        _logger = loggerFactory.CreateLogger<ClusterManager>();
    }

    public void SetSubscriptionPropagator(SubscriptionPropagator propagator)
    {
        _subscriptionPropagator = propagator ?? throw new ArgumentNullException(nameof(propagator));
    }

    public void SetDispatcherFactory(PeerAtLeastOnceDispatcherFactory dispatcherFactory)
    {
        _dispatcherFactory = dispatcherFactory ?? throw new ArgumentNullException(nameof(dispatcherFactory));
    }

    public ConcurrentDictionary<NodeIdentity, ClusterPeer> Peers => _peers;
    public InterestTable InterestTable { get; } = new();

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        EndPoint listenEndPoint = ResolveListenEndPoint();

        _listener = await _transport.ListenAsync(listenEndPoint, cancellationToken);
        _acceptTask = Task.Run(() => AcceptInboundConnectionsAsync(_lifetime.Token), _lifetime.Token);

        NodeIdentity self = _membershipProvider.Self;
        foreach (INodeDescriptor descriptor in _membershipProvider.Members)
        {
            bool isInitiator = self.Value.CompareTo(descriptor.Identity.Value) < 0;
            ClusterPeer peer = new(
                descriptor.Identity,
                descriptor.EndPoint,
                isInitiator,
                _transport,
                _options,
                _loggerFactory.CreateLogger<ClusterPeer>());

            peer.ConnectionReady += OnPeerConnectionReady;
            peer.ConnectionLost += OnPeerConnectionLost;
            peer.PeerDead += OnPeerDead;

            _peers[descriptor.Identity] = peer;
            await peer.StartAsync(cancellationToken);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;

        await _lifetime.CancelAsync();

        if (_acceptTask is not null)
        {
            try { await _acceptTask; } catch (OperationCanceledException) { }
        }

        foreach (Task backgroundTask in _backgroundTasks)
        {
            try { await backgroundTask; } catch (OperationCanceledException) { }
        }

        foreach (ClusterPeer peer in _peers.Values)
        {
            peer.ConnectionReady -= OnPeerConnectionReady;
            peer.ConnectionLost -= OnPeerConnectionLost;
            peer.PeerDead -= OnPeerDead;
            await peer.DisposeAsync();
        }

        if (_dispatcherFactory is not null)
        {
            await _dispatcherFactory.DisposeAsync();
        }

        if (_listener is not null)
        {
            await _listener.DisposeAsync();
        }
        _lifetime.Dispose();
    }

    private EndPoint ResolveListenEndPoint()
    {
        if (_options.ListenEndPoint is not null) return _options.ListenEndPoint;

        if (_membershipProvider.SelfEndPoint is not null) return _membershipProvider.SelfEndPoint;

        throw new InvalidOperationException(
            "ClusterOptions.ListenEndPoint must be configured before starting. " +
            "Set it via UseCluster(options => options.ListenEndPoint = ...) or UseStaticMembership.");
    }

    private void OnPeerConnectionReady(object? sender, IConnection connection)
    {
        ClusterPeer peer = (ClusterPeer)sender!;
        LogPeerConnectionReady(_logger, peer.RemoteIdentity);

        CancellationToken token = _lifetime.Token;

        Task streamAcceptTask = Task.Run(
            () => AcceptPeerStreamsAsync(peer, connection, token),
            token);

        Task snapshotTask = Task.Run(
            () => SendSnapshotOnConnectAsync(peer, connection, token),
            token);

        _backgroundTasks.Add(streamAcceptTask);
        _backgroundTasks.Add(snapshotTask);
    }

    private void OnPeerConnectionLost(object? sender, EventArgs eventArgs)
    {
        ClusterPeer peer = (ClusterPeer)sender!;
        if (_dispatcherFactory is not null)
        {
#pragma warning disable CA2012
            _ = _dispatcherFactory.RemoveAllForPeerAsync(peer.RemoteIdentity);
#pragma warning restore CA2012
        }
    }

    private void OnPeerDead(object? sender, EventArgs eventArgs)
    {
        ClusterPeer peer = (ClusterPeer)sender!;
        if (_dispatcherFactory is not null)
        {
#pragma warning disable CA2012
            _ = _dispatcherFactory.DrainAndRemoveAllForDeadPeerAsync(peer.RemoteIdentity, _lifetime.Token);
#pragma warning restore CA2012
        }
    }

    private async Task AcceptPeerStreamsAsync(ClusterPeer peer, IConnection connection, CancellationToken cancellationToken)
    {
        try
        {
            await foreach (IStream stream in connection.AcceptStreamsAsync(cancellationToken))
            {
                IStream capturedStream = stream;
                Task loopTask = Task.Run(
                    () => ProcessInboundStreamAsync(peer.RemoteIdentity, capturedStream, cancellationToken),
                    cancellationToken);
                _backgroundTasks.Add(loopTask);
            }
        }
        catch (OperationCanceledException) { }
#pragma warning disable CA1031
        catch (Exception unexpected)
        {
            LogStreamAcceptFailed(_logger, unexpected, peer.RemoteIdentity);
        }
#pragma warning restore CA1031
    }

    private async Task ProcessInboundStreamAsync(
        NodeIdentity sourcePeer,
        IStream stream,
        CancellationToken cancellationToken)
    {
        try
        {
            await foreach (Frame firstFrame in stream.ReceiveAsync(cancellationToken))
            {
                if (firstFrame.Kind == FrameKind.Control)
                {
                    HandleControlFrame(firstFrame.Payload, sourcePeer);
                }
                else if (firstFrame.Kind == FrameKind.Data || firstFrame.Kind == FrameKind.Ack)
                {
                    EnvelopeReceiverLoop receiverLoop = new(
                        (SynapseBus)_lazyBus.Value,
                        _typeRegistry,
                        _serializer,
                        _envelopeCodec,
                        sourcePeer,
                        (messageId, ack) => _ackRegistry.TryDispatch(messageId, ack),
                        _loggerFactory.CreateLogger<EnvelopeReceiverLoop>());
                    await receiverLoop.RunAsync(stream, firstFrame, cancellationToken);
                }
                break;
            }
        }
        catch (OperationCanceledException) { }
#pragma warning disable CA1031
        catch (Exception unexpected)
        {
            LogStreamProcessFailed(_logger, unexpected, sourcePeer);
        }
#pragma warning restore CA1031
        finally
        {
            await stream.DisposeAsync();
        }
    }

    private void HandleControlFrame(ReadOnlyMemory<byte> payload, NodeIdentity sourcePeer)
    {
        if (payload.Length == 0) return;

        try
        {
            (ControlMessageKind kind, ReadOnlyMemory<byte> body) = ControlFrameEncoder.Decode(payload);

            switch (kind)
            {
                case ControlMessageKind.SubscriptionSnapshot:
                    SubscriptionSnapshot snapshot = ControlFrameEncoder.DecodeSnapshot(body);
                    InterestTable.OnPeerSnapshot(sourcePeer, snapshot.TypeNames);
                    LogSnapshotApplied(_logger, sourcePeer, snapshot.TypeNames.Count);
                    if (_dispatcherFactory is not null && _peers.TryGetValue(sourcePeer, out ClusterPeer? snapshotPeer))
                    {
                        foreach (string typeName in snapshot.TypeNames)
                        {
                            _dispatcherFactory.EnsureForPeerTopic(snapshotPeer, typeName);
                        }
                    }
                    break;

                case ControlMessageKind.SubscriptionUpdate:
                    SubscriptionUpdate update = ControlFrameEncoder.DecodeUpdate(body);
                    InterestTable.OnPeerUpdate(sourcePeer, update.TypeName, update.Added);
                    LogUpdateApplied(_logger, sourcePeer, update.TypeName, update.Added);
                    if (_dispatcherFactory is not null && _peers.TryGetValue(sourcePeer, out ClusterPeer? updatePeer))
                    {
                        if (update.Added)
                        {
                            _dispatcherFactory.EnsureForPeerTopic(updatePeer, update.TypeName);
                        }
                        else
                        {
#pragma warning disable CA2012
                            _ = _dispatcherFactory.RemoveForPeerTopicAsync(sourcePeer, update.TypeName);
#pragma warning restore CA2012
                        }
                    }
                    break;
            }
        }
        catch (Exception decodeError) when (decodeError is not OperationCanceledException)
        {
            LogControlFrameDecodeFailed(_logger, decodeError, sourcePeer);
        }
    }

    private async Task SendSnapshotOnConnectAsync(
        ClusterPeer peer,
        IConnection connection,
        CancellationToken cancellationToken)
    {
        if (_subscriptionPropagator is null) return;

        try
        {
            await using IStream controlStream = await connection.OpenStreamAsync(cancellationToken);
            await _subscriptionPropagator.SendSnapshotAsync(controlStream, cancellationToken);
            LogSnapshotSent(_logger, peer.RemoteIdentity);
        }
        catch (OperationCanceledException) { }
        catch (Exception sendError)
        {
            LogSnapshotSendFailed(_logger, sendError, peer.RemoteIdentity);
        }
    }

    private async Task AcceptInboundConnectionsAsync(CancellationToken cancellationToken)
    {
        if (_listener is null) return;

        try
        {
            await foreach (IConnection connection in _listener.AcceptAsync(cancellationToken))
            {
                if (_peers.TryGetValue(connection.RemoteIdentity, out ClusterPeer? peer))
                {
                    peer.OnInboundConnection(connection);
                }
                else
                {
                    await connection.DisposeAsync();
                }
            }
        }
        catch (OperationCanceledException) { }
    }

    [LoggerMessage(EventId = 8001, Level = LogLevel.Debug,
        Message = "Peer {RemoteIdentity} connection ready; starting stream accept loop.")]
    private static partial void LogPeerConnectionReady(ILogger logger, NodeIdentity remoteIdentity);

    [LoggerMessage(EventId = 8002, Level = LogLevel.Warning,
        Message = "Stream accept loop for peer {RemoteIdentity} failed unexpectedly.")]
    private static partial void LogStreamAcceptFailed(ILogger logger, Exception exception, NodeIdentity remoteIdentity);

    [LoggerMessage(EventId = 8003, Level = LogLevel.Warning,
        Message = "Stream processing for peer {RemoteIdentity} failed unexpectedly.")]
    private static partial void LogStreamProcessFailed(ILogger logger, Exception exception, NodeIdentity remoteIdentity);

    [LoggerMessage(EventId = 8004, Level = LogLevel.Debug,
        Message = "Subscription snapshot sent to peer {RemoteIdentity}.")]
    private static partial void LogSnapshotSent(ILogger logger, NodeIdentity remoteIdentity);

    [LoggerMessage(EventId = 8005, Level = LogLevel.Warning,
        Message = "Failed to send subscription snapshot to peer {RemoteIdentity}.")]
    private static partial void LogSnapshotSendFailed(ILogger logger, Exception exception, NodeIdentity remoteIdentity);

    [LoggerMessage(EventId = 8006, Level = LogLevel.Warning,
        Message = "Failed to decode control frame from peer {RemoteIdentity}.")]
    private static partial void LogControlFrameDecodeFailed(ILogger logger, Exception exception, NodeIdentity remoteIdentity);

    [LoggerMessage(EventId = 8009, Level = LogLevel.Debug,
        Message = "Applied subscription snapshot from peer {SourcePeer}: {TypeCount} types.")]
    private static partial void LogSnapshotApplied(ILogger logger, NodeIdentity sourcePeer, int typeCount);

    [LoggerMessage(EventId = 8010, Level = LogLevel.Debug,
        Message = "Applied subscription update from peer {SourcePeer}: type '{TypeName}' added={Added}.")]
    private static partial void LogUpdateApplied(ILogger logger, NodeIdentity sourcePeer, string typeName, bool added);
}
