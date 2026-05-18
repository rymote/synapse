using Microsoft.Extensions.Logging.Abstractions;
using Rymote.Synapse.Persistence;
using Rymote.Synapse.Persistence.File;
using Rymote.Synapse.Persistence.File.Internal;
using Shouldly;
using Xunit;

namespace Rymote.Synapse.Tests.Persistence.File;

public class CursorStoreTests
{
    private static FileMessageLogOptions OptionsFor(string dataDirectory) => new()
    {
        DataDirectory = dataDirectory,
        CursorFlushInterval = TimeSpan.FromMilliseconds(20),
        CursorFlushMaxUpdates = 4
    };

    [Fact]
    public async Task Track_NewSubscription_StartsAtBeginning()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        await using CursorStore store = await CursorStore.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLogger<CursorStore>.Instance);

        SubscriptionId subscription = SubscriptionId.NewIdentity();
        LogPosition initial = store.TrackSubscription(subscription);

        initial.Value.ShouldBe(0ul);
    }

    [Fact]
    public async Task UpdateCursor_Then_Reload_PreservesPosition()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        SubscriptionId subscription = SubscriptionId.NewIdentity();
        LogPosition target = new(12345ul);

        await using (CursorStore first = await CursorStore.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLogger<CursorStore>.Instance))
        {
            first.TrackSubscription(subscription);
            first.UpdateCursor(subscription, target);
            await first.FlushAsync(TestContext.Current.CancellationToken);
        }

        await using CursorStore reopened = await CursorStore.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLogger<CursorStore>.Instance);
        LogPosition reloaded = reopened.TrackSubscription(subscription);

        reloaded.ShouldBe(target);
    }

    [Fact]
    public async Task CorruptCursorFile_LogsAndResetsToEmpty()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        await System.IO.File.WriteAllBytesAsync(
            Path.Combine(tempDirectory.Path, "cursors.bin"),
            [0xFF, 0xFE, 0xFD],
            TestContext.Current.CancellationToken);

        await using CursorStore store = await CursorStore.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLogger<CursorStore>.Instance);

        SubscriptionId subscription = SubscriptionId.NewIdentity();
        store.TrackSubscription(subscription).Value.ShouldBe(0ul);
    }

    [Fact]
    public async Task MinimumTrackedCursor_AcrossSubscriptions_IsMin()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        await using CursorStore store = await CursorStore.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLogger<CursorStore>.Instance);

        SubscriptionId fast = SubscriptionId.NewIdentity();
        SubscriptionId slow = SubscriptionId.NewIdentity();
        store.TrackSubscription(fast);
        store.TrackSubscription(slow);
        store.UpdateCursor(fast, new LogPosition(1000));
        store.UpdateCursor(slow, new LogPosition(100));

        store.MinimumTrackedCursor.Value.ShouldBe(100ul);
    }

    [Fact]
    public async Task Untrack_RemovesFromMinimumCalculation()
    {
        using FileMessageLogTempDirectory tempDirectory = new();
        await using CursorStore store = await CursorStore.OpenAsync(
            OptionsFor(tempDirectory.Path), NullLogger<CursorStore>.Instance);

        SubscriptionId fast = SubscriptionId.NewIdentity();
        SubscriptionId slow = SubscriptionId.NewIdentity();
        store.TrackSubscription(fast);
        store.TrackSubscription(slow);
        store.UpdateCursor(fast, new LogPosition(1000));
        store.UpdateCursor(slow, new LogPosition(100));

        store.UntrackSubscription(slow);

        store.MinimumTrackedCursor.Value.ShouldBe(1000ul);
    }
}
