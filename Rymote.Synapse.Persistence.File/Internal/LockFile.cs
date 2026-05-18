using Rymote.Synapse.Persistence;

namespace Rymote.Synapse.Persistence.File.Internal;

internal sealed class LockFile : IDisposable
{
    private readonly FileStream _stream;
    private int _disposed;

    private LockFile(FileStream stream)
    {
        _stream = stream;
    }

    public static LockFile Acquire(string dataDirectory)
    {
        ArgumentException.ThrowIfNullOrEmpty(dataDirectory);
        Directory.CreateDirectory(dataDirectory);

        string lockPath = Path.Combine(dataDirectory, "LOCK");
        try
        {
            FileStream stream = new(
                lockPath,
                FileMode.OpenOrCreate,
                FileAccess.ReadWrite,
                FileShare.None);
            return new LockFile(stream);
        }
        catch (IOException sharingViolation)
        {
            throw new LogStorageException(
                $"Data directory '{dataDirectory}' is locked by another process.",
                sharingViolation);
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1) return;
        _stream.Dispose();
    }
}
