using System.Collections.Immutable;
using System.Net;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using PublicIMembershipProvider = Rymote.Synapse.Cluster.IMembershipProvider;
using PublicINodeDescriptor = Rymote.Synapse.Cluster.INodeDescriptor;
using PublicMembershipChange = Rymote.Synapse.Cluster.MembershipChange;
using PublicMembershipChangeKind = Rymote.Synapse.Cluster.MembershipChangeKind;
using PublicNodeHealth = Rymote.Synapse.Cluster.NodeHealth;

namespace Rymote.Synapse.Cluster.Gossip.Internal;

internal sealed partial class GossipMembershipProvider : PublicIMembershipProvider, IAsyncDisposable
{
    private readonly GossipMembershipOptions _options;
    private readonly ILogger<GossipMembershipProvider> _logger;
    private readonly NodeIdentity _selfIdentity;
    private readonly MembershipChangeSubject _changeSubject;
    private readonly GossipMembershipTable _membershipTable;
    private readonly GossipUdpSocket _socket;
    private readonly GossipBroadcaster _broadcaster;
    private readonly GossipReceiver _receiver;
    private readonly CancellationTokenSource _tickerCancellationSource = new();
    private Task? _tickerTask;
    private ImmutableHashSet<string> _selfSubscriptions = ImmutableHashSet<string>.Empty;
    private bool _isDisposed;

    public GossipMembershipProvider(
        GossipMembershipOptions options,
        ILogger<GossipMembershipProvider> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _options = options;
        _logger = logger;

        _selfIdentity = options.SelfIdentity
            ?? GossipNodeIdentityResolver.ResolveIdentity(options.DataDirectory);

        _changeSubject = new MembershipChangeSubject();
        _membershipTable = new GossipMembershipTable(
            options.SuspectAfterSeconds,
            options.DeadAfterSeconds);

        SeedInitialPeers();

        _socket = new GossipUdpSocket(options.GossipPort);
        _broadcaster = new GossipBroadcaster(
            _socket,
            _membershipTable,
            options,
            _selfIdentity,
            logger);

        _receiver = new GossipReceiver(
            _socket,
            _membershipTable,
            _changeSubject,
            _selfIdentity,
            logger);

        _receiver.Start();
        _broadcaster.Start();
        StartTicker();

        LogProviderInitialized(_logger, _selfIdentity);
    }

    public NodeIdentity Self => _selfIdentity;

    public IReadOnlyCollection<PublicINodeDescriptor> Members
    {
        get
        {
            IReadOnlyList<GossipPeerState> snapshot = _membershipTable.Snapshot();
            return snapshot
                .Where(peerState => peerState.Health != PublicNodeHealth.Dead)
                .Select(peerState => (PublicINodeDescriptor)new GossipNodeDescriptor(
                    peerState.Identity,
                    peerState.EndPoint,
                    peerState.Health,
                    peerState.Subscriptions))
                .ToList();
        }
    }

    public IObservable<PublicMembershipChange> Changes => _changeSubject;

    public EndPoint? SelfEndPoint => _options.SelfEndPoint;

    public Task PublishSubscriptionAsync(string typeName, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_isDisposed, this);

        while (true)
        {
            ImmutableHashSet<string> current = _selfSubscriptions;
            ImmutableHashSet<string> next = current.Add(typeName);
            if (Interlocked.CompareExchange(ref _selfSubscriptions, next, current) == current)
            {
                break;
            }
        }

        _broadcaster.UpdateSelfSubscriptions(_selfSubscriptions);
        return Task.CompletedTask;
    }

    public Task WithdrawSubscriptionAsync(string typeName, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_isDisposed, this);

        while (true)
        {
            ImmutableHashSet<string> current = _selfSubscriptions;
            ImmutableHashSet<string> next = current.Remove(typeName);
            if (Interlocked.CompareExchange(ref _selfSubscriptions, next, current) == current)
            {
                break;
            }
        }

        _broadcaster.UpdateSelfSubscriptions(_selfSubscriptions);
        return Task.CompletedTask;
    }

    private void SeedInitialPeers()
    {
        foreach (GossipSeed seed in _options.Peers)
        {
            if (seed.Identity.Value == _selfIdentity.Value)
            {
                continue;
            }

            if (seed.EndPoint is IPEndPoint ipEndPoint)
            {
                _membershipTable.TryLearnPeer(seed.Identity.Value, ipEndPoint);
            }
        }
    }

    private void StartTicker()
    {
        _tickerTask = Task.Run(
            () => RunTickerAsync(_tickerCancellationSource.Token),
            _tickerCancellationSource.Token);
    }

    private async Task RunTickerAsync(CancellationToken cancellationToken)
    {
        TimeSpan tickInterval = TimeSpan.FromSeconds(
            Math.Min(_options.HeartbeatIntervalSeconds, 1.0));

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(tickInterval, cancellationToken).ConfigureAwait(false);

                DateTimeOffset now = DateTimeOffset.UtcNow;
                IReadOnlyList<PublicMembershipChange> changes = _membershipTable.Tick(now);

                foreach (PublicMembershipChange change in changes)
                {
                    _changeSubject.Publish(change);
                }
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_isDisposed)
        {
            return;
        }

        _isDisposed = true;

        await _tickerCancellationSource.CancelAsync().ConfigureAwait(false);

        if (_tickerTask is not null)
        {
            try
            {
                await _tickerTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        _tickerCancellationSource.Dispose();

        await _broadcaster.DisposeAsync().ConfigureAwait(false);
        await _receiver.DisposeAsync().ConfigureAwait(false);

        _socket.Dispose();
    }

    [LoggerMessage(EventId = 9200, Level = LogLevel.Information,
        Message = "Gossip membership provider initialized for node {NodeIdentity}.")]
    private static partial void LogProviderInitialized(ILogger logger, NodeIdentity nodeIdentity);
}
