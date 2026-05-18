using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Persistence.File;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Persistence.File;

public class FileMessageLogTests
{
    private static EnvelopeHeader SampleHeader(string typeName = "Test/v1") => new()
    {
        TypeName = typeName,
        MessageId = Guid.NewGuid(),
        Timestamp = DateTimeOffset.UtcNow,
        Headers = new Dictionary<string, string>(),
        DispatchHint = Rymote.Synapse.Dispatch.DispatchHint.AtLeastOnce,
        Attempt = 0
    };

    private static FileMessageLogOptions OptionsFor(string dataDirectory) => new()
    {
        DataDirectory = dataDirectory,
        SegmentSizeBytes = 4096,
        WriteCoalescingInterval = TimeSpan.FromMilliseconds(2),
        WriteCoalescingMaxBatchSize = 16,
        CursorFlushInterval = TimeSpan.FromMilliseconds(20),
        CursorFlushMaxUpdates = 8
    };

    [Fact]
    public async Task AppendThenRead_RoundTrips()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        await using FileMessageLog log = await FileMessageLog.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance);

        byte[] payload = [1, 2, 3];
        LogPosition appendedAt = await log.AppendAsync(SampleHeader("Hello/v1"), payload, TestContext.Current.CancellationToken);

        appendedAt.Value.ShouldBeGreaterThan(0ul);

        List<LoggedEnvelope> read = new();
        await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), TestContext.Current.CancellationToken))
        {
            read.Add(envelope);
            if (read.Count == 1) break;
        }

        read.Count.ShouldBe(1);
        read[0].Header.TypeName.ShouldBe("Hello/v1");
        read[0].Payload.ToArray().ShouldBe(payload);
    }

    [Fact]
    public async Task SegmentRoll_TransparentToReaders()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        FileMessageLogOptions options = OptionsFor(tempDirectory.Path);
        options.SegmentSizeBytes = 256;
        await using FileMessageLog log = await FileMessageLog.OpenAsync(
            options, NullLoggerFactory.Instance);

        for (int index = 0; index < 30; index++)
        {
            await log.AppendAsync(SampleHeader(), new byte[] { (byte)index }, TestContext.Current.CancellationToken);
        }

        List<LoggedEnvelope> read = new();
        await foreach (LoggedEnvelope envelope in log.ReadFromAsync(new LogPosition(0), TestContext.Current.CancellationToken))
        {
            read.Add(envelope);
            if (read.Count >= 30) break;
        }

        read.Count.ShouldBe(30);
    }

    [Fact]
    public async Task TailNotifier_WakesReader()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        await using FileMessageLog log = await FileMessageLog.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance);

        Task readerTask = Task.Run(async () =>
        {
            await foreach (LoggedEnvelope _ in log.ReadFromAsync(new LogPosition(0), TestContext.Current.CancellationToken))
            {
                return;
            }
        }, TestContext.Current.CancellationToken);

        await Task.Delay(20, TestContext.Current.CancellationToken);
        await log.AppendAsync(SampleHeader(), new byte[] { 99 }, TestContext.Current.CancellationToken);

        Task winner = await Task.WhenAny(readerTask, Task.Delay(2000, TestContext.Current.CancellationToken));
        winner.ShouldBe(readerTask);
    }

    [Fact]
    public async Task TrackedSubscription_AcksAdvance_AndSegmentsDelete()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        FileMessageLogOptions options = OptionsFor(tempDirectory.Path);
        options.SegmentSizeBytes = 256;
        await using FileMessageLog log = await FileMessageLog.OpenAsync(
            options, NullLoggerFactory.Instance);

        SubscriptionId subscription = SubscriptionId.NewIdentity();
        log.TrackSubscription(subscription);

        LogPosition lastPosition = default;
        for (int index = 0; index < 30; index++)
        {
            lastPosition = await log.AppendAsync(SampleHeader(), new byte[] { (byte)index }, TestContext.Current.CancellationToken);
        }

        string segmentsDir = Path.Combine(tempDirectory.Path, "segments");
        int beforeAck = Directory.EnumerateFiles(segmentsDir, "*.seg").Count();
        beforeAck.ShouldBeGreaterThan(1);

        await log.AcknowledgeAsync(subscription, lastPosition, TestContext.Current.CancellationToken);
        await Task.Delay(150, TestContext.Current.CancellationToken);

        int afterAck = Directory.EnumerateFiles(segmentsDir, "*.seg").Count();
        afterAck.ShouldBeLessThan(beforeAck);
        afterAck.ShouldBeGreaterThanOrEqualTo(1);
    }
}
