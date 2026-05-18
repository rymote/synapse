using System.Net;
using MessagePack;
using MessagePack.Resolvers;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;

namespace Rymote.Synapse.Cluster.Gossip.Internal;

internal sealed partial class GossipReceiver : IAsyncDisposable
{
    private static readonly MessagePackSerializerOptions SerializerOptions =
        MessagePackSerializerOptions.Standard
            .WithResolver(ContractlessStandardResolverAllowPrivate.Instance);

    private readonly GossipUdpSocket _socket;
    private readonly GossipMembershipTable _membershipTable;
    private readonly MembershipChangeSubject _changeSubject;
    private readonly NodeIdentity _selfIdentity;
    private readonly ILogger _logger;
    private readonly CancellationTokenSource _cancellationTokenSource = new();
    private Task? _runningTask;

    public GossipReceiver(
        GossipUdpSocket socket,
        GossipMembershipTable membershipTable,
        MembershipChangeSubject changeSubject,
        NodeIdentity selfIdentity,
        ILogger logger)
    {
        _socket = socket;
        _membershipTable = membershipTable;
        _changeSubject = changeSubject;
        _selfIdentity = selfIdentity;
        _logger = logger;
    }

    public void Start()
    {
        _runningTask = Task.Run(
            () => RunAsync(_cancellationTokenSource.Token),
            _cancellationTokenSource.Token);
    }

    private async Task RunAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                System.Net.Sockets.UdpReceiveResult result =
                    await _socket.ReceiveAsync(cancellationToken).ConfigureAwait(false);

                ProcessPacket(result.Buffer, result.RemoteEndPoint);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception receiveException)
            {
                LogReceiveFailed(_logger, receiveException);
            }
        }
    }

    private void ProcessPacket(byte[] buffer, IPEndPoint remoteEndPoint)
    {
        HeartbeatMessage message;
        try
        {
            message = MessagePackSerializer.Deserialize<HeartbeatMessage>(buffer, SerializerOptions);
        }
        catch (Exception deserializationException)
        {
            LogDeserializationFailed(_logger, remoteEndPoint, deserializationException);
            return;
        }

        if (message.SenderIdentity == _selfIdentity.Value)
        {
            return;
        }

        if (!TryParseEndPoint(message.SenderEndPoint, out IPEndPoint? senderEndPoint) || senderEndPoint is null)
        {
            LogInvalidEndPoint(_logger, message.SenderEndPoint);
            return;
        }

        DateTimeOffset now = DateTimeOffset.UtcNow;
        PeerUpdateResult updateResult = _membershipTable.Update(
            message.SenderIdentity,
            senderEndPoint,
            message.SenderSubscriptions,
            now);

        if (updateResult == PeerUpdateResult.NewlyAdded)
        {
            GossipNodeDescriptor descriptor = new(
                new Rymote.Synapse.NodeIdentity(message.SenderIdentity),
                senderEndPoint,
                Rymote.Synapse.Cluster.NodeHealth.Alive,
                message.SenderSubscriptions.ToHashSet());
            _changeSubject.Publish(new Rymote.Synapse.Cluster.MembershipChange(
                descriptor,
                Rymote.Synapse.Cluster.MembershipChangeKind.Joined));
        }

        foreach (HeartbeatPeerInfo peerInfo in message.KnownPeers)
        {
            if (peerInfo.Identity == _selfIdentity.Value)
            {
                continue;
            }

            if (TryParseEndPoint(peerInfo.EndPoint, out IPEndPoint? peerEndPoint) && peerEndPoint is not null)
            {
                _membershipTable.TryLearnPeer(peerInfo.Identity, peerEndPoint);
            }
        }
    }

    private static bool TryParseEndPoint(string endPointString, out IPEndPoint? endPoint)
    {
        endPoint = null;

        if (string.IsNullOrEmpty(endPointString))
        {
            return false;
        }

        int lastColonIndex = endPointString.LastIndexOf(':');
        if (lastColonIndex < 0)
        {
            return false;
        }

        ReadOnlySpan<char> hostPart = endPointString.AsSpan(0, lastColonIndex);
        ReadOnlySpan<char> portPart = endPointString.AsSpan(lastColonIndex + 1);

        if (!int.TryParse(portPart, out int port))
        {
            return false;
        }

        if (!IPAddress.TryParse(hostPart, out IPAddress? address))
        {
            return false;
        }

        endPoint = new IPEndPoint(address, port);
        return true;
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

    [LoggerMessage(EventId = 9210, Level = LogLevel.Warning,
        Message = "Error receiving gossip UDP packet.")]
    private static partial void LogReceiveFailed(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 9211, Level = LogLevel.Warning,
        Message = "Failed to deserialize gossip heartbeat from {RemoteEndPoint}.")]
    private static partial void LogDeserializationFailed(ILogger logger, IPEndPoint remoteEndPoint, Exception exception);

    [LoggerMessage(EventId = 9212, Level = LogLevel.Warning,
        Message = "Received gossip heartbeat with unparseable endpoint string '{EndPointString}'.")]
    private static partial void LogInvalidEndPoint(ILogger logger, string endPointString);
}
