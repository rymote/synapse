using System.Collections.Immutable;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Rymote.Synapse;
using Rymote.Synapse.Cluster;
using StackExchange.Redis;

namespace Rymote.Synapse.Cluster.Redis.Internal;

internal sealed partial class MembersCache : IDisposable
{
    private readonly IConnectionMultiplexer _multiplexer;
    private readonly RedisMembershipOptions _options;
    private readonly ILogger _logger;
    private ImmutableArray<INodeDescriptor> _cachedMembers = [];
    private DateTimeOffset _cacheExpiresAt = DateTimeOffset.MinValue;
    private readonly SemaphoreSlim _refreshLock = new(1, 1);

    public MembersCache(
        IConnectionMultiplexer multiplexer,
        RedisMembershipOptions options,
        ILogger logger)
    {
        _multiplexer = multiplexer;
        _options = options;
        _logger = logger;
    }

    public IReadOnlyCollection<INodeDescriptor> Get()
    {
        if (DateTimeOffset.UtcNow < _cacheExpiresAt)
        {
            return _cachedMembers;
        }

        _ = RefreshAsync();
        return _cachedMembers;
    }

    public async Task RefreshAsync()
    {
        if (!await _refreshLock.WaitAsync(0).ConfigureAwait(false))
        {
            return;
        }

        try
        {
            ImmutableArray<INodeDescriptor> freshMembers = await ScanMembersAsync().ConfigureAwait(false);
            _cachedMembers = freshMembers;
            _cacheExpiresAt = DateTimeOffset.UtcNow.AddSeconds(1);
        }
        finally
        {
            _refreshLock.Release();
        }
    }

    private async Task<ImmutableArray<INodeDescriptor>> ScanMembersAsync()
    {
        try
        {
            IDatabase database = _multiplexer.GetDatabase();
            IServer server = _multiplexer.GetServers().FirstOrDefault(s => s.IsConnected)
                ?? throw new InvalidOperationException("No connected Redis server available.");

            string keyPattern = RedisKeyBuilder.MemberKeyPattern(_options.ClusterName);
            string selfKey = RedisKeyBuilder.MemberKey(_options.ClusterName, _options.SelfIdentity);

            ImmutableArray<INodeDescriptor>.Builder builder = ImmutableArray.CreateBuilder<INodeDescriptor>();

            await foreach (RedisKey key in server.KeysAsync(pattern: keyPattern).ConfigureAwait(false))
            {
                string keyString = (string?)key ?? string.Empty;
                if (keyString == selfKey)
                {
                    continue;
                }

                INodeDescriptor? descriptor = await TryReadMemberAsync(database, keyString).ConfigureAwait(false);
                if (descriptor is not null)
                {
                    builder.Add(descriptor);
                }
            }

            return builder.ToImmutable();
        }
        catch (Exception scanException)
        {
            LogScanFailed(_logger, scanException);
            return _cachedMembers;
        }
    }

    private async Task<INodeDescriptor?> TryReadMemberAsync(IDatabase database, string key)
    {
        try
        {
            HashEntry[] entries = await database.HashGetAllAsync(key).ConfigureAwait(false);
            if (entries.Length == 0)
            {
                return null;
            }

            string? endpointValue = null;
            string? subscriptionsJson = null;

            foreach (HashEntry entry in entries)
            {
                string fieldName = (string?)entry.Name ?? string.Empty;
                if (fieldName == "endpoint")
                {
                    endpointValue = (string?)entry.Value;
                }
                else if (fieldName == "subscriptions")
                {
                    subscriptionsJson = (string?)entry.Value;
                }
            }

            if (string.IsNullOrEmpty(endpointValue))
            {
                return null;
            }

            string[] subscriptions = string.IsNullOrEmpty(subscriptionsJson)
                ? []
                : JsonSerializer.Deserialize<string[]>(subscriptionsJson) ?? [];

            string guidString = key[(key.LastIndexOf(':') + 1)..];
            if (!Guid.TryParseExact(guidString, "N", out Guid guidValue))
            {
                return null;
            }

            NodeIdentity identity = new(guidValue);
            return RedisNodeDescriptor.FromHash(identity, endpointValue, subscriptions);
        }
        catch (Exception readException)
        {
            LogMemberReadFailed(_logger, readException, key);
            return null;
        }
    }

    public void Dispose()
    {
        _refreshLock.Dispose();
    }

    [LoggerMessage(EventId = 9201, Level = LogLevel.Warning,
        Message = "Failed to scan Redis membership keys.")]
    private static partial void LogScanFailed(ILogger logger, Exception exception);

    [LoggerMessage(EventId = 9202, Level = LogLevel.Warning,
        Message = "Failed to read member hash at key '{Key}'.")]
    private static partial void LogMemberReadFailed(ILogger logger, Exception exception, string key);
}
