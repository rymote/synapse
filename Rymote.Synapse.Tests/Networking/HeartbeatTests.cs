namespace Rymote.Synapse.Tests.Networking;

using global::Rymote.Synapse.Net.Heartbeat;
using global::Rymote.Synapse.Networking;
using Microsoft.Extensions.Logging.Abstractions;
using Shouldly;
using Xunit;

public class HeartbeatTests
{
    [Fact]
    public async Task MissedHeartbeats_TriggersOnTimeout()
    {
        TaskCompletionSource<string> timeoutReason = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int pingsSent = 0;

        await using HeartbeatLoop loop = new(
            sendControlFrame: (_, kind, _) =>
            {
                if (kind == FrameKind.Ping)
                {
                    Interlocked.Increment(ref pingsSent);
                }
                return ValueTask.CompletedTask;
            },
            onTimeout: (reason, _) =>
            {
                timeoutReason.TrySetResult(reason);
                return ValueTask.CompletedTask;
            },
            keepAliveInterval: TimeSpan.FromMilliseconds(20),
            maxMissedHeartbeats: 3,
            logger: NullLogger.Instance);

        string reason = await timeoutReason.Task.WaitAsync(
            TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);

        reason.ShouldBe("heartbeat_timeout");
        pingsSent.ShouldBeGreaterThanOrEqualTo(3);
    }

    [Fact]
    public async Task OnPongReceived_ResetsMissCounter_PreventsTimeout()
    {
        TaskCompletionSource<string> timeoutReason = new(TaskCreationOptions.RunContinuationsAsynchronously);
        HeartbeatLoop? loopInstance = null;

        loopInstance = new HeartbeatLoop(
            sendControlFrame: (_, kind, _) =>
            {
                if (kind == FrameKind.Ping)
                {
                    loopInstance?.OnPongReceived();
                }
                return ValueTask.CompletedTask;
            },
            onTimeout: (reason, _) =>
            {
                timeoutReason.TrySetResult(reason);
                return ValueTask.CompletedTask;
            },
            keepAliveInterval: TimeSpan.FromMilliseconds(20),
            maxMissedHeartbeats: 3,
            logger: NullLogger.Instance);

        await Task.Delay(150, TestContext.Current.CancellationToken);
        timeoutReason.Task.IsCompleted.ShouldBeFalse();

        await loopInstance.DisposeAsync();
    }
}
