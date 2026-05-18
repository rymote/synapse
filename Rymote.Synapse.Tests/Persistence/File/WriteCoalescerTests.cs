using System.Buffers;
using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Persistence.File;
using Rymote.Synapse.Persistence.File.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Persistence.File;

public class WriteCoalescerTests
{
    private static byte[] EncodeSampleRecord()
    {
        LoggedEnvelopeRecord record = new()
        {
            Header = new EnvelopeHeader
            {
                TypeName = "Test/v1",
                MessageId = Guid.NewGuid(),
                Timestamp = DateTimeOffset.UtcNow,
                Headers = new Dictionary<string, string>(),
                DispatchHint = Rymote.Synapse.Dispatch.DispatchHint.AtLeastOnce,
                Attempt = 0
            },
            PayloadBytes = [9, 9, 9],
            AppendedAtTicks = DateTimeOffset.UtcNow.UtcTicks
        };
        ArrayBufferWriter<byte> writer = new();
        RecordCodec.Encode(record, writer);
        return writer.WrittenMemory.ToArray();
    }

    private static FileMessageLogOptions OptionsFor(string dataDirectory) => new()
    {
        DataDirectory = dataDirectory,
        SegmentSizeBytes = 1024,
        WriteCoalescingInterval = TimeSpan.FromMilliseconds(5),
        WriteCoalescingMaxBatchSize = 4
    };

    [Fact]
    public async Task Append_SingleRecord_Completes()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        SegmentDirectory directory = new(tempDirectory.Path);
        TailNotifier notifier = new();
        await using WriteCoalescer coalescer = WriteCoalescer.Open(
            OptionsFor(tempDirectory.Path), directory, notifier,
            NullLogger<WriteCoalescer>.Instance);

        LogPosition position = await coalescer.AppendAsync(
            EncodeSampleRecord(),
            TestContext.Current.CancellationToken);

        position.Value.ShouldBeGreaterThan(0ul);
    }

    [Fact]
    public async Task Append_Concurrent_RecordsAllComplete()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        SegmentDirectory directory = new(tempDirectory.Path);
        TailNotifier notifier = new();
        await using WriteCoalescer coalescer = WriteCoalescer.Open(
            OptionsFor(tempDirectory.Path), directory, notifier,
            NullLogger<WriteCoalescer>.Instance);

        Task<LogPosition>[] tasks = Enumerable.Range(0, 20)
            .Select(_ => coalescer.AppendAsync(EncodeSampleRecord(), TestContext.Current.CancellationToken).AsTask())
            .ToArray();

        LogPosition[] positions = await Task.WhenAll(tasks);

        positions.Length.ShouldBe(20);
        positions.Distinct().Count().ShouldBe(20);
    }

    [Fact]
    public async Task Append_PastSegmentSize_RollsToNewSegment()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        SegmentDirectory directory = new(tempDirectory.Path);
        TailNotifier notifier = new();
        FileMessageLogOptions options = OptionsFor(tempDirectory.Path);
        options.SegmentSizeBytes = 256;
        await using WriteCoalescer coalescer = WriteCoalescer.Open(
            options, directory, notifier,
            NullLogger<WriteCoalescer>.Instance);

        for (int index = 0; index < 30; index++)
        {
            await coalescer.AppendAsync(EncodeSampleRecord(), TestContext.Current.CancellationToken);
        }

        directory.SegmentIds.Count.ShouldBeGreaterThan(1);
    }
}
