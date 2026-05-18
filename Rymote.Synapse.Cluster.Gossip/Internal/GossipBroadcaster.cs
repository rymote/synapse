using System.Collections.Immutable;
using System.Net;
using MessagePack;
using MessagePack.Resolvers;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;

namespace Rymote.Synapse.Cluster.Gossip.Internal;

internal sealed partial class GossipBroadcaster : IAsyncDisposable
{
    private static readonly MessagePackSerializerOptions SerializerOptions =
        MessagePackSerializerOptions.Standard
            .WithResolver(ContractlessStandardResolverAllowPrivate.Instance);

    private readonly GossipUdpSocket _socket;
    private readonly GossipMembershipTable _membershipTable;
    private readonly GossipMembershipOptions _options;
    private readonly NodeIdentity _selfIdentity;
    private readonly ILogger _logger;
    private readonly CancellationTokenSource _cancellationTokenSource = new();
    private Task? _runningTask;

    private ImmutableHashSet<string> _selfSubscriptions = ImmutableHashSet<string>.Empty;

    public GossipBroadcaster(
        GossipUdpSocket socket,
        GossipMembershipTable membershipTable,
        GossipMembershipOptions options,
        NodeIdentity selfIdentity,
        ILogger logger)
    {
        _socket = socket;
        _membershipTable = membershipTable;
        _options = options;
        _selfIdentity = selfIdentity;
        _logger = logger;
    }

    public void UpdateSelfSubscriptions(ImmutableHashSet<string> subscriptions)
    {
        _selfSubscriptions = subscriptions;
    }

    public void Start()
    {
        _runningTask = Task.Run(
            () => RunAsync(_cancellationTokenSource.Token),
            _cancellationTokenSource.Token);
    }

    private async Task RunAsync(CancellationToken cancellationToken)
    {
        TimeSpan heartbeatInterval = TimeSpan.FromSeconds(_options.HeartbeatIntervalSeconds);

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(heartbeatInterval, cancellationToken).ConfigureAwait(false);
                await BroadcastHeartbeatAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task BroadcastHeartbeatAsync(CancellationToken cancellationToken)
    {
        IReadOnlyList<GossipPeerState> currentPeers = _membershipTable.Snapshot();

        List<HeartbeatPeerInfo> knownPeers = currentPeers
            .Select(peerState => new HeartbeatPeerInfo
            {
                Identity = peerState.Identity.Value,
                EndPoint = peerState.EndPoint.ToString()
            })
            .ToList();

        HeartbeatMessage message = new()
        {
            SenderIdentity = _selfIdentity.Value,
            SenderEndPoint = _options.SelfEndPoint.ToString() ?? "",
            KnownPeers = knownPeers,
            SenderSubscriptions = [.. _selfSubscriptions],
            SentAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
        };

        byte[] datagram = MessagePackSerializer.Serialize(message, SerializerOptions, cancellationToken);

        IReadOnlyList<IPEndPoint> destinations = _membershipTable.GetAllKnownEndPoints();

        foreach (IPEndPoint destination in destinations)
        {
            try
            {
                await _socket.SendAsync(datagram, destination, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception sendException)
            {
                LogSendFailed(_logger, destination, sendException);
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _cancellationTokenSource.CancelAsync().ConfigureAwait(false);

        if (_runningTask is not null)
        {
            try
            {
                await _runningTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        _cancellationTokenSource.Dispose();
    }

    [LoggerMessage(EventId = 9201, Level = LogLevel.Warning,
        Message = "Failed to send gossip heartbeat to {Destination}.")]
    private static partial void LogSendFailed(ILogger logger, IPEndPoint destination, Exception exception);
}
