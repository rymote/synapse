namespace Rymote.Synapse.Net.Heartbeat;

using Microsoft.Extensions.Logging;
using Rymote.Synapse.Networking;

public sealed partial class HeartbeatLoop : IAsyncDisposable
{
    private readonly Func<ReadOnlyMemory<byte>, FrameKind, CancellationToken, ValueTask> _sendControlFrame;
    private readonly Func<string, CancellationToken, ValueTask> _onTimeout;
    private readonly TimeSpan _keepAliveInterval;
    private readonly int _maxMissedHeartbeats;
    private readonly ILogger _logger;
    private readonly CancellationTokenSource _stopSource = new();
    private readonly Task _loop;
    private int _missedPongs;
    private int _disposed;

    public HeartbeatLoop(
        Func<ReadOnlyMemory<byte>, FrameKind, CancellationToken, ValueTask> sendControlFrame,
        Func<string, CancellationToken, ValueTask> onTimeout,
        TimeSpan keepAliveInterval,
        int maxMissedHeartbeats,
        ILogger logger)
    {
        _sendControlFrame = sendControlFrame ?? throw new ArgumentNullException(nameof(sendControlFrame));
        _onTimeout = onTimeout ?? throw new ArgumentNullException(nameof(onTimeout));
        _keepAliveInterval = keepAliveInterval;
        _maxMissedHeartbeats = maxMissedHeartbeats;
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _loop = Task.Run(RunAsync);
    }

    public void OnPongReceived()
    {
        Interlocked.Exchange(ref _missedPongs, 0);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        await _stopSource.CancelAsync();
        try
        {
            await _loop;
        }
        catch (OperationCanceledException) { }
        _stopSource.Dispose();
    }

    private async Task RunAsync()
    {
        try
        {
            while (!_stopSource.IsCancellationRequested)
            {
                await Task.Delay(_keepAliveInterval, _stopSource.Token);

                try
                {
                    await _sendControlFrame(ReadOnlyMemory<byte>.Empty, FrameKind.Ping, _stopSource.Token);
                }
                catch (OperationCanceledException) { break; }
                catch (Exception sendError)
                {
                    LogPingSendFailed(_logger, sendError);
                    return;
                }

                int currentMissed = Interlocked.Increment(ref _missedPongs);
                if (currentMissed >= _maxMissedHeartbeats)
                {
                    await _onTimeout("heartbeat_timeout", _stopSource.Token);
                    return;
                }
            }
        }
        catch (OperationCanceledException) { }
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Heartbeat ping send failed.")]
    private static partial void LogPingSendFailed(ILogger logger, Exception exception);
}
