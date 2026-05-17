namespace Rymote.Synapse.Dispatch;

using System.Threading.Channels;
using Rymote.Synapse.Failure;

public abstract record DispatchPolicy
{
    public sealed record Synchronous : DispatchPolicy;

    public sealed record FireAndForget(
        int Capacity = 1024,
        BoundedChannelFullMode FullMode = BoundedChannelFullMode.Wait) : DispatchPolicy;

    public sealed record AtLeastOnce(
        int MaxAttempts,
        IBackoffPolicy Backoff,
        DeadLetterDestination DeadLetter) : DispatchPolicy;

    public static DispatchPolicy Default { get; } = new Synchronous();
}
