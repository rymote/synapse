using Rymote.Synapse.Persistence;

namespace Rymote.Synapse.Persistence.File.Internal;

internal sealed class TailNotifier
{
    private readonly object _stateLock = new();
    private LogPosition _latestPosition = new(0);
    private TaskCompletionSource<LogPosition> _waiters =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public LogPosition LatestPosition
    {
        get { lock (_stateLock) return _latestPosition; }
    }

    public void Publish(LogPosition position)
    {
        TaskCompletionSource<LogPosition> toSignal;
        lock (_stateLock)
        {
            if (position.Value > _latestPosition.Value)
            {
                _latestPosition = position;
            }
            toSignal = _waiters;
            _waiters = new TaskCompletionSource<LogPosition>(TaskCreationOptions.RunContinuationsAsynchronously);
        }
        toSignal.TrySetResult(position);
    }

    public async Task<LogPosition> WaitAsync(LogPosition observedUpTo, CancellationToken cancellationToken)
    {
        TaskCompletionSource<LogPosition> waiter;
        lock (_stateLock)
        {
            if (_latestPosition.Value > observedUpTo.Value)
            {
                return _latestPosition;
            }
            waiter = _waiters;
        }

        using CancellationTokenRegistration registration = cancellationToken.Register(
            static state => ((TaskCompletionSource<LogPosition>)state!).TrySetCanceled(),
            waiter);
        LogPosition signaled = await waiter.Task.ConfigureAwait(false);

        lock (_stateLock)
        {
            return _latestPosition.Value > signaled.Value ? _latestPosition : signaled;
        }
    }
}
