using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Persistence.File;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Persistence.File;

public class FileMessageLogCrashRecoveryTests
{
    private static EnvelopeHeader SampleHeader() => new()
    {
        TypeName = "Test/v1",
        MessageId = Guid.NewGuid(),
        Timestamp = DateTimeOffset.UtcNow,
        Headers = new Dictionary<string, string>(),
        DispatchHint = Rymote.Synapse.Dispatch.DispatchHint.AtLeastOnce,
        Attempt = 0
    };

    private static FileMessageLogOptions OptionsFor(string dataDirectory) => new()
    {
        DataDirectory = dataDirectory,
        WriteCoalescingInterval = TimeSpan.FromMilliseconds(5),
        WriteCoalescingMaxBatchSize = 8,
        CursorFlushInterval = TimeSpan.FromMilliseconds(20),
        CursorFlushMaxUpdates = 4
    };

    [Fact]
    public async Task Recovery_PartialTailWrite_RecoversAfterReopen()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        await using (FileMessageLog log = await FileMessageLog.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance))
        {
            await log.AppendAsync(SampleHeader(), new byte[] { 1 }, TestContext.Current.CancellationToken);
            await log.AppendAsync(SampleHeader(), new byte[] { 2 }, TestContext.Current.CancellationToken);
        }

        string segmentsDir = Path.Combine(tempDirectory.Path, "segments");
        string segmentPath = Directory.GetFiles(segmentsDir, "*.seg").Single();
        using (FileStream stream = new(segmentPath, FileMode.Append, FileAccess.Write))
        {
            stream.Write(new byte[] { 0, 1, 2 });
        }

        await using FileMessageLog reopened = await FileMessageLog.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance);

        List<LoggedEnvelope> read = new();
        await foreach (LoggedEnvelope envelope in reopened.ReadFromAsync(new LogPosition(0), TestContext.Current.CancellationToken))
        {
            read.Add(envelope);
            if (read.Count == 2) break;
        }
        read.Count.ShouldBe(2);
    }

    [Fact]
    public async Task Recovery_LostCursorFile_RedeliversFromBeginning()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        SubscriptionId subscription = SubscriptionId.NewIdentity();
        LogPosition position;

        await using (FileMessageLog log = await FileMessageLog.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance))
        {
            log.TrackSubscription(subscription);
            position = await log.AppendAsync(SampleHeader(), new byte[] { 1 }, TestContext.Current.CancellationToken);
            await log.AcknowledgeAsync(subscription, position, TestContext.Current.CancellationToken);
            await Task.Delay(50, TestContext.Current.CancellationToken);
        }

        string cursorsPath = Path.Combine(tempDirectory.Path, "cursors.bin");
        System.IO.File.Delete(cursorsPath);

        await using FileMessageLog reopened = await FileMessageLog.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance);
        LogPosition reopenedCursor = reopened.TrackSubscription(subscription);

        reopenedCursor.Value.ShouldBe(0ul);
    }

    [Fact]
    public async Task Recovery_ManifestVersionMismatch_ThrowsOnOpen()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        await using (FileMessageLog _ = await FileMessageLog.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance)) { }

        string manifestPath = Path.Combine(tempDirectory.Path, "manifest.bin");
        byte[] bytes = System.IO.File.ReadAllBytes(manifestPath);
        bytes[8] = 0xFF;
        System.IO.File.WriteAllBytes(manifestPath, bytes);

        await Should.ThrowAsync<LogStorageException>(async () =>
        {
            await using FileMessageLog _ = await FileMessageLog.OpenAsync(
                OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance);
        });
    }

    [Fact]
    public async Task Recovery_SecondProcessOpens_FailsFast()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        await using FileMessageLog first = await FileMessageLog.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance);

        await Should.ThrowAsync<LogStorageException>(async () =>
        {
            await using FileMessageLog _ = await FileMessageLog.OpenAsync(
                OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance);
        });
    }

    [Fact]
    public async Task Recovery_AppendsContinuePastReopen()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        LogPosition firstPosition;
        await using (FileMessageLog first = await FileMessageLog.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance))
        {
            firstPosition = await first.AppendAsync(SampleHeader(), new byte[] { 1 }, TestContext.Current.CancellationToken);
        }

        await using FileMessageLog reopened = await FileMessageLog.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLoggerFactory.Instance);
        LogPosition secondPosition = await reopened.AppendAsync(SampleHeader(), new byte[] { 2 }, TestContext.Current.CancellationToken);

        secondPosition.Value.ShouldBeGreaterThan(firstPosition.Value);
    }
}
