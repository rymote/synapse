using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace Rymote.Synapse.Cluster.Redis.Internal;

internal sealed partial class RedisHeartbeatLoop : IAsyncDisposable
{
    private readonly IConnectionMultiplexer _multiplexer;
    private readonly RedisMembershipOptions _options;
    private readonly ILogger _logger;
    private readonly CancellationTokenSource _cancellationTokenSource = new();
    private Task? _runningTask;

    public RedisHeartbeatLoop(
        IConnectionMultiplexer multiplexer,
        RedisMembershipOptions options,
        ILogger logger)
    {
        _multiplexer = multiplexer;
        _options = options;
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
        TimeSpan heartbeatInterval = TimeSpan.FromSeconds(_options.HeartbeatIntervalSeconds);

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(heartbeatInterval, cancellationToken).ConfigureAwait(false);
                await RefreshHeartbeatAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task RefreshHeartbeatAsync(CancellationToken cancellationToken)
    {
        try
        {
            IDatabase database = _multiplexer.GetDatabase();
            string selfKey = RedisKeyBuilder.MemberKey(_options.ClusterName, _options.SelfIdentity);
            long nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            TimeSpan ttl = TimeSpan.FromSeconds(_options.HeartbeatTtlSeconds);

            await database.HashSetAsync(selfKey, "last_heartbeat", nowMs).ConfigureAwait(false);
            await database.KeyExpireAsync(selfKey, ttl).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception heartbeatException)
        {
            LogHeartbeatFailed(_logger, heartbeatException);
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

    [LoggerMessage(EventId = 9101, Level = LogLevel.Warning,
        Message = "Redis heartbeat refresh failed.")]
    private static partial void LogHeartbeatFailed(ILogger logger, Exception exception);
}
