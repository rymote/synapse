using System.Collections.Immutable;
using System.Net;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using StackExchange.Redis;
using PublicIMembershipProvider = Rymote.Synapse.Cluster.IMembershipProvider;
using PublicINodeDescriptor = Rymote.Synapse.Cluster.INodeDescriptor;
using PublicMembershipChange = Rymote.Synapse.Cluster.MembershipChange;

namespace Rymote.Synapse.Cluster.Redis.Internal;

internal sealed partial class RedisMembershipProvider : PublicIMembershipProvider, IAsyncDisposable
{
    private readonly RedisMembershipOptions _options;
    private readonly IConnectionMultiplexer _multiplexer;
    private readonly ILogger<RedisMembershipProvider> _logger;
    private readonly MembershipChangeSubject _changeSubject;
    private readonly MembersCache _membersCache;
    private readonly RedisHeartbeatLoop _heartbeatLoop;
    private readonly RedisSubscriptionListener _subscriptionListener;
    private ImmutableHashSet<string> _selfSubscriptions = ImmutableHashSet<string>.Empty;
    private bool _isDisposed;

    public RedisMembershipProvider(
        RedisMembershipOptions options,
        IConnectionMultiplexer multiplexer,
        ILogger<RedisMembershipProvider> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(multiplexer);
        ArgumentNullException.ThrowIfNull(logger);

        _options = options;
        _multiplexer = multiplexer;
        _logger = logger;

        _changeSubject = new MembershipChangeSubject();
        _membersCache = new MembersCache(multiplexer, options, logger);
        _heartbeatLoop = new RedisHeartbeatLoop(multiplexer, options, logger);
        _subscriptionListener = new RedisSubscriptionListener(
            multiplexer,
            options,
            _changeSubject,
            _membersCache,
            logger);

        _ = InitializeAsync();
    }

    public NodeIdentity Self => _options.SelfIdentity;

    public IReadOnlyCollection<PublicINodeDescriptor> Members => _membersCache.Get();

    public IObservable<PublicMembershipChange> Changes => _changeSubject;

    public EndPoint? SelfEndPoint => _options.SelfEndPoint;

    public async Task PublishSubscriptionAsync(string typeName, CancellationToken cancellationToken)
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

        await UpdateSelfHashSubscriptionsAsync(cancellationToken).ConfigureAwait(false);
        await PublishEnvelopeAsync(MembershipChangeKind.Subscription, cancellationToken).ConfigureAwait(false);
    }

    public async Task WithdrawSubscriptionAsync(string typeName, CancellationToken cancellationToken)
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

        await UpdateSelfHashSubscriptionsAsync(cancellationToken).ConfigureAwait(false);
        await PublishEnvelopeAsync(MembershipChangeKind.Subscription, cancellationToken).ConfigureAwait(false);
    }

    private async Task InitializeAsync()
    {
        try
        {
            await RegisterSelfAsync(CancellationToken.None).ConfigureAwait(false);
            await _subscriptionListener.StartAsync(CancellationToken.None).ConfigureAwait(false);
            _heartbeatLoop.Start();
            await PublishEnvelopeAsync(MembershipChangeKind.Join, CancellationToken.None).ConfigureAwait(false);
            LogProviderInitialized(_logger, _options.SelfIdentity);
        }
        catch (Exception initializationException)
        {
            LogInitializationFailed(_logger, initializationException);
        }
    }

    private async Task RegisterSelfAsync(CancellationToken cancellationToken)
    {
        IDatabase database = _multiplexer.GetDatabase();
        string selfKey = RedisKeyBuilder.MemberKey(_options.ClusterName, _options.SelfIdentity);
        string endpointString = FormatEndPoint(_options.SelfEndPoint);
        long nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        TimeSpan ttl = TimeSpan.FromSeconds(_options.HeartbeatTtlSeconds);

        HashEntry[] entries =
        [
            new HashEntry("endpoint", endpointString),
            new HashEntry("last_heartbeat", nowMs),
            new HashEntry("subscriptions", "[]")
        ];

        await database.HashSetAsync(selfKey, entries).ConfigureAwait(false);
        await database.KeyExpireAsync(selfKey, ttl).ConfigureAwait(false);
    }

    private async Task UpdateSelfHashSubscriptionsAsync(CancellationToken cancellationToken)
    {
        try
        {
            IDatabase database = _multiplexer.GetDatabase();
            string selfKey = RedisKeyBuilder.MemberKey(_options.ClusterName, _options.SelfIdentity);
            string subscriptionsJson = JsonSerializer.Serialize(_selfSubscriptions.ToArray());
            await database.HashSetAsync(selfKey, "subscriptions", subscriptionsJson).ConfigureAwait(false);
        }
        catch (Exception updateException)
        {
            LogSubscriptionUpdateFailed(_logger, updateException);
        }
    }

    private async Task PublishEnvelopeAsync(
        MembershipChangeKind kind,
        CancellationToken cancellationToken)
    {
        try
        {
            ISubscriber subscriber = _multiplexer.GetSubscriber();
            string channel = RedisKeyBuilder.MembershipEventsChannel(_options.ClusterName);

            MembershipChangeEnvelope envelope = new()
            {
                Kind = kind,
                NodeId = _options.SelfIdentity.Value.ToString("N"),
                Endpoint = FormatEndPoint(_options.SelfEndPoint),
                Subscriptions = [.. _selfSubscriptions]
            };

            string json = JsonSerializer.Serialize(envelope);
            await subscriber.PublishAsync(
                RedisChannel.Literal(channel),
                json).ConfigureAwait(false);
        }
        catch (Exception publishException)
        {
            LogPublishFailed(_logger, publishException, kind);
        }
    }

    private static string FormatEndPoint(EndPoint endPoint) => endPoint switch
    {
        IPEndPoint ipEndPoint => $"{ipEndPoint.Address}:{ipEndPoint.Port}",
        DnsEndPoint dnsEndPoint => $"{dnsEndPoint.Host}:{dnsEndPoint.Port}",
        _ => endPoint.ToString() ?? string.Empty
    };

    public async ValueTask DisposeAsync()
    {
        if (_isDisposed)
        {
            return;
        }

        _isDisposed = true;

        await _heartbeatLoop.DisposeAsync().ConfigureAwait(false);
        await _subscriptionListener.DisposeAsync().ConfigureAwait(false);

        try
        {
            IDatabase database = _multiplexer.GetDatabase();
            string selfKey = RedisKeyBuilder.MemberKey(_options.ClusterName, _options.SelfIdentity);
            await database.KeyDeleteAsync(selfKey).ConfigureAwait(false);
        }
        catch (Exception deleteException)
        {
            LogSelfKeyDeleteFailed(_logger, deleteException);
        }

        try
        {
            await PublishEnvelopeAsync(MembershipChangeKind.Leave, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception leaveException)
        {
            LogLeavePublishFailed(_logger, leaveException);
        }

        _membersCache.Dispose();
        _multiplexer.Dispose();
    }

    [LoggerMessage(EventId = 9001, Level = LogLevel.Information,
        Message = "Redis membership provider initialized for node {NodeIdentity}.")]
    private static partial void LogProviderInitialized(ILogger logger, NodeIdentity nodeIdentity);

    [LoggerMessage(EventId = 9002, Level = LogLevel.Error,
        Message = "Redis membership provider initialization failed.")]
    private static partial void LogInitializationFailed(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 9003, Level = LogLevel.Warning,
        Message = "Failed to update subscription list in Redis.")]
    private static partial void LogSubscriptionUpdateFailed(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 9004, Level = LogLevel.Warning,
        Message = "Failed to publish membership envelope for kind {Kind}.")]
    private static partial void LogPublishFailed(ILogger logger, Exception exception, MembershipChangeKind kind);

    [LoggerMessage(EventId = 9005, Level = LogLevel.Warning,
        Message = "Failed to delete self membership key from Redis during shutdown.")]
    private static partial void LogSelfKeyDeleteFailed(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 9006, Level = LogLevel.Warning,
        Message = "Failed to publish leave envelope during shutdown.")]
    private static partial void LogLeavePublishFailed(ILogger logger, Exception exception);
}
