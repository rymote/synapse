namespace Rymote.Synapse.Persistence.File;

public sealed class FileMessageLogOptions
{
    public required string DataDirectory { get; set; }

    public long SegmentSizeBytes { get; set; } = 64L * 1024 * 1024;

    public TimeSpan WriteCoalescingInterval { get; set; } = TimeSpan.FromMilliseconds(5);
    public int WriteCoalescingMaxBatchSize { get; set; } = 1024;

    public TimeSpan CursorFlushInterval { get; set; } = TimeSpan.FromMilliseconds(100);
    public int CursorFlushMaxUpdates { get; set; } = 512;

    public int MaxRecordSizeBytes { get; set; } = 16 * 1024 * 1024;

    public bool CreateDirectoryIfMissing { get; set; } = true;
}
