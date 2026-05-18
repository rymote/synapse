using System.Collections.Concurrent;
using MessagePack;
using MessagePack.Resolvers;
using Microsoft.Extensions.Logging;
using Rymote.Synapse.Persistence;

namespace Rymote.Synapse.Persistence.File.Internal;

internal sealed partial class CursorStore : IAsyncDisposable
{
    private const string CursorsFileName = "cursors.bin";
    private const string CursorsTempFileName = "cursors.bin.tmp";

    private static readonly MessagePackSerializerOptions SerializerOptions =
        MessagePackSerializer.DefaultOptions.WithResolver(ContractlessStandardResolverAllowPrivate.Instance);

    private readonly string _cursorsPath;
    private readonly string _cursorsTempPath;
    private readonly FileMessageLogOptions _options;
    private readonly ILogger<CursorStore> _logger;
    private readonly ConcurrentDictionary<SubscriptionId, LogPosition> _cursors = new();
    private readonly SemaphoreSlim _flushSerializer = new(initialCount: 1, maxCount: 1);
    private readonly CancellationTokenSource _flushLifetime = new();
    private readonly Task _flushLoop;
    private int _pendingUpdates;
    private int _disposed;

    private CursorStore(string dataDirectory, FileMessageLogOptions options, ILogger<CursorStore> logger)
    {
        _cursorsPath = Path.Combine(dataDirectory, CursorsFileName);
        _cursorsTempPath = Path.Combine(dataDirectory, CursorsTempFileName);
        _options = options;
        _logger = logger;
        _flushLoop = Task.Run(() => FlushLoopAsync(_flushLifetime.Token), _flushLifetime.Token);
    }

    public LogPosition MinimumTrackedCursor
    {
        get
        {
            ulong minimum = ulong.MaxValue;
            bool any = false;
            foreach (LogPosition cursor in _cursors.Values)
            {
                if (cursor.Value < minimum)
                {
                    minimum = cursor.Value;
                }
                any = true;
            }
            return any ? new LogPosition(minimum) : new LogPosition(0);
        }
    }

    public static async Task<CursorStore> OpenAsync(FileMessageLogOptions options, ILogger<CursorStore> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        Directory.CreateDirectory(options.DataDirectory);
        CursorStore store = new(options.DataDirectory, options, logger);
        await store.LoadFromDiskAsync().ConfigureAwait(false);
        return store;
    }

    public LogPosition TrackSubscription(SubscriptionId subscriptionId)
    {
        return _cursors.GetOrAdd(subscriptionId, new LogPosition(0));
    }

    public void UntrackSubscription(SubscriptionId subscriptionId)
    {
        _cursors.TryRemove(subscriptionId, out _);
        Interlocked.Increment(ref _pendingUpdates);
    }

    public void UpdateCursor(SubscriptionId subscriptionId, LogPosition position)
    {
        _cursors.AddOrUpdate(subscriptionId, position, (_, existing) =>
            position.Value > existing.Value ? position : existing);
        Interlocked.Increment(ref _pendingUpdates);
    }

    public async Task FlushAsync(CancellationToken cancellationToken)
    {
        await _flushSerializer.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await FlushOnceAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _flushSerializer.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;

        await _flushLifetime.CancelAsync().ConfigureAwait(false);
        try { await _flushLoop.ConfigureAwait(false); } catch (OperationCanceledException) { }

        try
        {
            await FlushOnceAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception flushFailure)
        {
            LogFinalFlushFailed(_logger, flushFailure);
        }

        _flushSerializer.Dispose();
        _flushLifetime.Dispose();
    }

    private async Task FlushLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await Task.Delay(_options.CursorFlushInterval, cancellationToken).ConfigureAwait(false);
                int snapshot = Interlocked.Exchange(ref _pendingUpdates, 0);
                if (snapshot == 0) continue;
                await FlushAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) { }
    }

    private async Task FlushOnceAsync(CancellationToken cancellationToken)
    {
        CursorEntry[] entries = _cursors
            .Select(static pair => new CursorEntry { SubscriptionId = pair.Key.Value, PositionValue = pair.Value.Value })
            .ToArray();
        byte[] body = MessagePackSerializer.Serialize(entries, SerializerOptions, cancellationToken: CancellationToken.None);

        await using (FileStream tempStream = new(
            _cursorsTempPath,
            FileMode.Create,
            FileAccess.Write,
            FileShare.None))
        {
            await tempStream.WriteAsync(body, cancellationToken).ConfigureAwait(false);
            tempStream.Flush(flushToDisk: true);
        }
        System.IO.File.Move(_cursorsTempPath, _cursorsPath, overwrite: true);
    }

    private async Task LoadFromDiskAsync()
    {
        if (!System.IO.File.Exists(_cursorsPath))
        {
            return;
        }

        try
        {
            byte[] body = await System.IO.File.ReadAllBytesAsync(_cursorsPath).ConfigureAwait(false);
            if (body.Length == 0) return;
            CursorEntry[] entries = MessagePackSerializer.Deserialize<CursorEntry[]>(body, SerializerOptions);
            foreach (CursorEntry entry in entries)
            {
                SubscriptionId subscription = new(entry.SubscriptionId);
                _cursors[subscription] = new LogPosition(entry.PositionValue);
            }
        }
#pragma warning disable CA1031 // Intentional broad catch: corrupt cursor file is always recoverable by reset.
        catch (Exception loadFailure)
        {
            LogCursorLoadFailed(_logger, loadFailure, _cursorsPath);
            _cursors.Clear();
        }
#pragma warning restore CA1031
    }

    [LoggerMessage(EventId = 9101, Level = LogLevel.Warning,
        Message = "Failed to load cursor sidecar at '{Path}'; resetting cursors to empty.")]
    private static partial void LogCursorLoadFailed(ILogger logger, Exception exception, string path);

    [LoggerMessage(EventId = 9102, Level = LogLevel.Error,
        Message = "Final cursor flush during disposal failed.")]
    private static partial void LogFinalFlushFailed(ILogger logger, Exception exception);
}
