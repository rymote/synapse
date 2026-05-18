using System.Text.Json;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using StackExchange.Redis;
using PublicMembershipChange = Rymote.Synapse.Cluster.MembershipChange;
using PublicMembershipChangeKind = Rymote.Synapse.Cluster.MembershipChangeKind;

namespace Rymote.Synapse.Cluster.Redis.Internal;

internal sealed partial class RedisSubscriptionListener : IAsyncDisposable
{
    private readonly IConnectionMultiplexer _multiplexer;
    private readonly RedisMembershipOptions _options;
    private readonly MembershipChangeSubject _changeSubject;
    private readonly MembersCache _membersCache;
    private readonly ILogger _logger;
    private ISubscriber? _subscriber;

    public RedisSubscriptionListener(
        IConnectionMultiplexer multiplexer,
        RedisMembershipOptions options,
        MembershipChangeSubject changeSubject,
        MembersCache membersCache,
        ILogger logger)
    {
        _multiplexer = multiplexer;
        _options = options;
        _changeSubject = changeSubject;
        _membersCache = membersCache;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _subscriber = _multiplexer.GetSubscriber();
        string channel = RedisKeyBuilder.MembershipEventsChannel(_options.ClusterName);

        await _subscriber.SubscribeAsync(
            RedisChannel.Literal(channel),
            HandleMessage).ConfigureAwait(false);
    }

    private void HandleMessage(RedisChannel channel, RedisValue message)
    {
        try
        {
            string? messageText = (string?)message;
            if (string.IsNullOrEmpty(messageText))
            {
                return;
            }

            MembershipChangeEnvelope? envelope =
                JsonSerializer.Deserialize<MembershipChangeEnvelope>(messageText);
            if (envelope is null)
            {
                return;
            }

            if (!Guid.TryParseExact(envelope.NodeId, "N", out Guid guidValue))
            {
                return;
            }

            NodeIdentity nodeIdentity = new(guidValue);

            if (nodeIdentity.Value == _options.SelfIdentity.Value)
            {
                return;
            }

            _ = Task.Run(() => ProcessEnvelopeAsync(envelope, nodeIdentity));
        }
        catch (Exception handlerException)
        {
            LogMessageHandlerFailed(_logger, handlerException);
        }
    }

    private async Task ProcessEnvelopeAsync(MembershipChangeEnvelope envelope, NodeIdentity nodeIdentity)
    {
        await _membersCache.RefreshAsync().ConfigureAwait(false);

        PublicMembershipChangeKind publicKind = envelope.Kind switch
        {
            MembershipChangeKind.Join => PublicMembershipChangeKind.Joined,
            MembershipChangeKind.Leave => PublicMembershipChangeKind.Left,
            MembershipChangeKind.Subscription => PublicMembershipChangeKind.Updated,
            _ => PublicMembershipChangeKind.Updated
        };

        Rymote.Synapse.Cluster.INodeDescriptor? nodeDescriptor = _membersCache.Get()
            .FirstOrDefault(member => member.Identity.Value == nodeIdentity.Value);

        if (nodeDescriptor is null && envelope.Kind == MembershipChangeKind.Leave)
        {
            nodeDescriptor = RedisNodeDescriptor.FromHash(
                nodeIdentity,
                envelope.Endpoint,
                envelope.Subscriptions);
        }

        if (nodeDescriptor is null)
        {
            return;
        }

        _changeSubject.Publish(new PublicMembershipChange(nodeDescriptor, publicKind));
    }

    public async ValueTask DisposeAsync()
    {
        if (_subscriber is not null)
        {
            string channel = RedisKeyBuilder.MembershipEventsChannel(_options.ClusterName);
            await _subscriber.UnsubscribeAsync(RedisChannel.Literal(channel)).ConfigureAwait(false);
        }
    }

    [LoggerMessage(EventId = 9301, Level = LogLevel.Warning,
        Message = "Failed to handle Redis membership pub/sub message.")]
    private static partial void LogMessageHandlerFailed(ILogger logger, Exception exception);
}
