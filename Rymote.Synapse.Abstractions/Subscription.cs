namespace Rymote.Synapse;

using Rymote.Synapse.Failure;

public sealed class Subscription : IAsyncDisposable
{
    private readonly Func<ValueTask> _disposeCallback;
    private int _disposed;

    internal Subscription(SubscriptionId identifier, Func<ValueTask> disposeCallback)
    {
        Identifier = identifier;
        _disposeCallback = disposeCallback
            ?? throw new ArgumentNullException(nameof(disposeCallback));
    }

    public SubscriptionId Identifier { get; }

    public IFailurePolicy? FailurePolicy { get; private set; }

    public Subscription OnFailure(IFailurePolicy failurePolicy)
    {
        ArgumentNullException.ThrowIfNull(failurePolicy);
        FailurePolicy = failurePolicy;
        return this;
    }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return ValueTask.CompletedTask;
        }

        return _disposeCallback();
    }
}

