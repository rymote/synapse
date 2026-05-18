namespace Rymote.Synapse.Tests.Persistence.Memory;

using System.Collections.Immutable;
using global::Rymote.Synapse.Persistence;
using global::Rymote.Synapse.Persistence.Memory;
using Shouldly;
using Xunit;

public partial class InMemoryMessageLogTests
{
    private static InMemoryMessageLog NewLog(int maxLogSize = 1024) =>
        new(new MemoryPersistenceOptions { MaxLogSize = maxLogSize });

    private static EnvelopeHeader SampleHeader(string typeName = "Sample/v1") => new()
    {
        TypeName = typeName,
        MessageId = Guid.CreateVersion7(),
        Timestamp = DateTimeOffset.UtcNow,
        Headers = ImmutableDictionary<string, string>.Empty
    };

    [Fact]
    public async Task AppendThenRead_RoundTrips()
    {
        await using InMemoryMessageLog log = NewLog();
        EnvelopeHeader header = SampleHeader();
        byte[] payload = [1, 2, 3];

        LogPosition position = await log.AppendAsync(header, payload, TestContext.Current.CancellationToken);

        position.Value.ShouldBeGreaterThan(0UL);

        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        List<LoggedEnvelope> collected = [];
        readCts.CancelAfter(TimeSpan.FromMilliseconds(100));
        try
        {
            await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), readCts.Token))
            {
                collected.Add(envelope);
                if (collected.Count >= 1) break;
            }
        }
        catch (OperationCanceledException) { }

        collected.Count.ShouldBe(1);
        collected[0].Position.ShouldBe(position);
        collected[0].Header.TypeName.ShouldBe(header.TypeName);
        collected[0].Payload.ToArray().ShouldBe(payload);
    }

    [Fact]
    public async Task AppendThenRead_PositionsAreMonotonic()
    {
        await using InMemoryMessageLog log = NewLog();

        LogPosition first = await log.AppendAsync(SampleHeader(), new byte[] { 1 }, TestContext.Current.CancellationToken);
        LogPosition second = await log.AppendAsync(SampleHeader(), new byte[] { 2 }, TestContext.Current.CancellationToken);
        LogPosition third = await log.AppendAsync(SampleHeader(), new byte[] { 3 }, TestContext.Current.CancellationToken);

        second.Value.ShouldBeGreaterThan(first.Value);
        third.Value.ShouldBeGreaterThan(second.Value);
    }

    [Fact]
    public async Task Read_BlocksWhenCaughtUp_ReturnsOnAppend()
    {
        await using InMemoryMessageLog log = NewLog();

        Task<LoggedEnvelope> readTask = Task.Run(async () =>
        {
            await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), TestContext.Current.CancellationToken))
            {
                return envelope;
            }
            throw new InvalidOperationException("Reader exited without yielding.");
        });

        await Task.Delay(50, TestContext.Current.CancellationToken);
        readTask.IsCompleted.ShouldBeFalse();

        await log.AppendAsync(SampleHeader(), new byte[] { 7 }, TestContext.Current.CancellationToken);

        LoggedEnvelope result = await readTask.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);
        result.Payload.ToArray().ShouldBe(new byte[] { 7 });
    }

    [Fact]
    public async Task Read_HonoursCancellation()
    {
        await using InMemoryMessageLog log = NewLog();

        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromMilliseconds(50));

        List<LoggedEnvelope> collected = [];
        try
        {
            await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), readCts.Token))
            {
                collected.Add(envelope);
            }
        }
        catch (OperationCanceledException) { }

        collected.ShouldBeEmpty();
    }

    [Fact]
    public async Task AppendThenRead_FromMidLog_SkipsEarlierEntries()
    {
        await using InMemoryMessageLog log = NewLog();

        LogPosition first = await log.AppendAsync(SampleHeader(), new byte[] { 1 }, TestContext.Current.CancellationToken);
        LogPosition second = await log.AppendAsync(SampleHeader(), new byte[] { 2 }, TestContext.Current.CancellationToken);
        LogPosition third = await log.AppendAsync(SampleHeader(), new byte[] { 3 }, TestContext.Current.CancellationToken);

        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromMilliseconds(150));

        List<LoggedEnvelope> collected = [];
        try
        {
            await foreach (LoggedEnvelope envelope in log.ReadFromAsync(first, readCts.Token))
            {
                collected.Add(envelope);
                if (collected.Count >= 2) break;
            }
        }
        catch (OperationCanceledException) { }

        collected.Count.ShouldBe(2);
        collected[0].Position.ShouldBe(second);
        collected[1].Position.ShouldBe(third);
    }

    [Fact]
    public async Task Acknowledge_AdvancesCursorForSingleSubscriber_EvictsAckdEntries()
    {
        await using InMemoryMessageLog log = NewLog();
        SubscriptionId subscription = SubscriptionId.NewIdentity();
        log.TrackSubscription(subscription);

        LogPosition first = await log.AppendAsync(SampleHeader(), new byte[] { 1 }, TestContext.Current.CancellationToken);
        LogPosition second = await log.AppendAsync(SampleHeader(), new byte[] { 2 }, TestContext.Current.CancellationToken);
        LogPosition third = await log.AppendAsync(SampleHeader(), new byte[] { 3 }, TestContext.Current.CancellationToken);

        await log.AcknowledgeAsync(subscription, second, TestContext.Current.CancellationToken);

        // After ack to second, entries first and second should be evicted; third remains.
        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromMilliseconds(150));

        List<LoggedEnvelope> remaining = [];
        try
        {
            await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), readCts.Token))
            {
                remaining.Add(envelope);
            }
        }
        catch (OperationCanceledException) { }

        remaining.Count.ShouldBe(1);
        remaining[0].Position.ShouldBe(third);
    }

    [Fact]
    public async Task Acknowledge_HoldsEntriesUntilAllSubscribersAck()
    {
        await using InMemoryMessageLog log = NewLog();
        SubscriptionId slowSubscriber = SubscriptionId.NewIdentity();
        SubscriptionId fastSubscriber = SubscriptionId.NewIdentity();
        log.TrackSubscription(slowSubscriber);
        log.TrackSubscription(fastSubscriber);

        LogPosition first = await log.AppendAsync(SampleHeader(), new byte[] { 1 }, TestContext.Current.CancellationToken);
        LogPosition second = await log.AppendAsync(SampleHeader(), new byte[] { 2 }, TestContext.Current.CancellationToken);
        LogPosition third = await log.AppendAsync(SampleHeader(), new byte[] { 3 }, TestContext.Current.CancellationToken);

        await log.AcknowledgeAsync(fastSubscriber, third, TestContext.Current.CancellationToken);
        await log.AcknowledgeAsync(slowSubscriber, first, TestContext.Current.CancellationToken);

        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromMilliseconds(150));

        List<LoggedEnvelope> remaining = [];
        try
        {
            await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), readCts.Token))
            {
                remaining.Add(envelope);
            }
        }
        catch (OperationCanceledException) { }

        remaining.Count.ShouldBe(2);
        remaining[0].Position.ShouldBe(second);
        remaining[1].Position.ShouldBe(third);
    }

    [Fact]
    public async Task Acknowledge_IsMonotonic_StaleAckIsNoop()
    {
        await using InMemoryMessageLog log = NewLog();
        SubscriptionId subscription = SubscriptionId.NewIdentity();
        log.TrackSubscription(subscription);

        LogPosition first = await log.AppendAsync(SampleHeader(), new byte[] { 1 }, TestContext.Current.CancellationToken);
        LogPosition second = await log.AppendAsync(SampleHeader(), new byte[] { 2 }, TestContext.Current.CancellationToken);

        await log.AcknowledgeAsync(subscription, second, TestContext.Current.CancellationToken);
        await log.AcknowledgeAsync(subscription, first, TestContext.Current.CancellationToken); // stale ack

        // Both entries should be evicted; the second ack must not "un-advance" the cursor.
        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromMilliseconds(150));

        List<LoggedEnvelope> remaining = [];
        try
        {
            await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), readCts.Token))
            {
                remaining.Add(envelope);
            }
        }
        catch (OperationCanceledException) { }

        remaining.ShouldBeEmpty();
    }

    [Fact]
    public async Task UntrackSubscription_ReleasesPin_AllowsEviction()
    {
        await using InMemoryMessageLog log = NewLog();
        SubscriptionId stuckSubscriber = SubscriptionId.NewIdentity();
        SubscriptionId activeSubscriber = SubscriptionId.NewIdentity();
        log.TrackSubscription(stuckSubscriber);
        log.TrackSubscription(activeSubscriber);

        LogPosition first = await log.AppendAsync(SampleHeader(), new byte[] { 1 }, TestContext.Current.CancellationToken);
        LogPosition second = await log.AppendAsync(SampleHeader(), new byte[] { 2 }, TestContext.Current.CancellationToken);

        await log.AcknowledgeAsync(activeSubscriber, second, TestContext.Current.CancellationToken);

        // stuckSubscriber pins both entries — neither should be evicted yet.
        using CancellationTokenSource readCts1 = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts1.CancelAfter(TimeSpan.FromMilliseconds(150));
        int beforeUntrack = 0;
        try
        {
            await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), readCts1.Token))
            {
                beforeUntrack++;
            }
        }
        catch (OperationCanceledException) { }
        beforeUntrack.ShouldBe(2);

        // Drop the stuck subscriber — both entries become eligible for eviction.
        log.UntrackSubscription(stuckSubscriber);

        using CancellationTokenSource readCts2 = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts2.CancelAfter(TimeSpan.FromMilliseconds(150));
        int afterUntrack = 0;
        try
        {
            await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), readCts2.Token))
            {
                afterUntrack++;
            }
        }
        catch (OperationCanceledException) { }
        afterUntrack.ShouldBe(0);
    }

    [Fact]
    public void TrackSubscription_ReturnsCurrentLogTip()
    {
        InMemoryMessageLog log = NewLog();
        SubscriptionId subscription = SubscriptionId.NewIdentity();

        LogPosition tip = log.TrackSubscription(subscription);

        tip.Value.ShouldBe(0UL);
    }

    [Fact]
    public async Task Append_BlocksWhenLogFull_UnblocksOnEviction()
    {
        await using InMemoryMessageLog log = NewLog(maxLogSize: 2);
        SubscriptionId subscription = SubscriptionId.NewIdentity();
        log.TrackSubscription(subscription);

        LogPosition first = await log.AppendAsync(SampleHeader(), new byte[] { 1 }, TestContext.Current.CancellationToken);
        LogPosition second = await log.AppendAsync(SampleHeader(), new byte[] { 2 }, TestContext.Current.CancellationToken);

        ValueTask<LogPosition> blockedAppend = log.AppendAsync(
            SampleHeader(), new byte[] { 3 }, TestContext.Current.CancellationToken);

        await Task.Delay(50, TestContext.Current.CancellationToken);
        blockedAppend.IsCompleted.ShouldBeFalse();

        await log.AcknowledgeAsync(subscription, first, TestContext.Current.CancellationToken);

        LogPosition third = await blockedAppend.AsTask().WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);
        third.Value.ShouldBeGreaterThan(second.Value);
    }

    [Fact]
    public async Task DisposeAsync_CompletesPendingReaders()
    {
        InMemoryMessageLog log = NewLog();

        Task readTask = Task.Run(async () =>
        {
            try
            {
                await foreach (LoggedEnvelope _ in log.ReadFromAsync(new LogPosition(0), TestContext.Current.CancellationToken))
                {
                }
            }
            catch (OperationCanceledException) { }
            catch (ObjectDisposedException) { }
        }, TestContext.Current.CancellationToken);

        await Task.Delay(50, TestContext.Current.CancellationToken);
        await log.DisposeAsync();

        await readTask.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Concurrent_AppendAndAck_NoLostOrDuplicatedEntries()
    {
        await using InMemoryMessageLog log = NewLog(maxLogSize: 10_000);
        SubscriptionId subscription = SubscriptionId.NewIdentity();
        log.TrackSubscription(subscription);

        const int appenderCount = 8;
        const int perAppender = 100;
        const int totalExpected = appenderCount * perAppender;

        Task[] appenders = Enumerable.Range(0, appenderCount).Select(appenderIndex => Task.Run(async () =>
        {
            for (int messageIndex = 0; messageIndex < perAppender; messageIndex++)
            {
                int messageValue = appenderIndex * perAppender + messageIndex;
                await log.AppendAsync(
                    SampleHeader($"Worker{appenderIndex}/Msg{messageIndex}"),
                    BitConverter.GetBytes(messageValue),
                    TestContext.Current.CancellationToken);
            }
        }, TestContext.Current.CancellationToken)).ToArray();

        await Task.WhenAll(appenders).WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        HashSet<int> seen = new();
        using CancellationTokenSource readCts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readCts.CancelAfter(TimeSpan.FromSeconds(3));
        try
        {
            await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), readCts.Token))
            {
                int value = BitConverter.ToInt32(envelope.Payload.Span);
                seen.Add(value).ShouldBeTrue($"Duplicate value: {value}");
                if (seen.Count == totalExpected) break;
            }
        }
        catch (OperationCanceledException) { }

        seen.Count.ShouldBe(totalExpected);
    }
}
